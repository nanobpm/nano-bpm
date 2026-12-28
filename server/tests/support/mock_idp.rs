//! In-process mock OIDC identity provider for the OIDC tests (epic #2533).
//!
//! Serves, on `127.0.0.1:<ephemeral>`:
//! - `GET /.well-known/openid-configuration` (issuer, `jwks_uri`, `token_endpoint`);
//! - `GET /jwks` (one ES256 key, counted in [`MockIdp::jwks_hits`]);
//! - `POST /token`: the OAuth2 client-credentials grant, form encoded
//!   (`grant_type`, `client_id`, `client_secret`, optional `audience`), exactly
//!   what a Camunda SDK sends with `CAMUNDA_AUTH_STRATEGY=OAUTH`;
//! - `GET /authorize` + `POST /token` `authorization_code`: the browser login
//!   flow with PKCE (S256) and `nonce` (#2706). `/authorize` signs in the
//!   user set with [`MockIdp::set_login_user`] without a page, and redirects
//!   to `redirect_uri` with `code` and `state`; the token endpoint checks the
//!   code (single use), `client_id`, `redirect_uri` and the `code_verifier`,
//!   and answers with an ID token (`aud` = the client, the request's `nonce`).
//!   A confidential client authenticates with `client_secret_basic` or
//!   `client_secret_post`, whichever [`MockIdp::set_token_auth_methods`]
//!   advertises (absent: `client_secret_basic` only, the specified default).
//!
//! The server runs on its own thread and runtime, so it works from plain
//! `#[test]` functions while the gateway under test is a separate process.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "shared integration-test support: not every harness uses every helper, and \
clippy.toml allow-unwrap-in-tests does not cover non-#[test] code under tests/"
)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Form, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::routing::{get, post};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};

/// The key id the IdP publishes.
pub const KID: &str = "mock-key-1";

/// An ES256 signing key with its public JWK.
pub struct SigningKey {
    pub kid: String,
    enc: EncodingKey,
    pub jwk: Value,
}

impl SigningKey {
    pub fn generate(kid: &str) -> Self {
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let raw = kp.public_key_raw();
        assert_eq!(raw.len(), 65, "uncompressed P-256 point");
        Self {
            kid: kid.to_string(),
            enc: EncodingKey::from_ec_pem(kp.serialize_pem().as_bytes()).unwrap(),
            jwk: json!({
                "kty": "EC", "crv": "P-256", "kid": kid, "use": "sig", "alg": "ES256",
                "x": URL_SAFE_NO_PAD.encode(&raw[1..33]),
                "y": URL_SAFE_NO_PAD.encode(&raw[33..65]),
            }),
        }
    }

    /// Signs `claims` as an ES256 JWT carrying this key's `kid`.
    pub fn sign(&self, claims: &Value) -> String {
        let mut h = Header::new(Algorithm::ES256);
        h.kid = Some(self.kid.clone());
        jsonwebtoken::encode(&h, claims, &self.enc).unwrap()
    }
}

/// Seconds since the epoch.
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

struct Shared {
    issuer: String,
    key: SigningKey,
    /// client_id -> client_secret.
    clients: HashMap<String, String>,
    audience: String,
    jwks_hits: AtomicUsize,
    /// The `sub` `/authorize` signs in.
    login_user: std::sync::Mutex<String>,
    /// Lifetime of minted ID tokens, in seconds.
    id_token_ttl: std::sync::atomic::AtomicU64,
    /// Outstanding authorization codes.
    codes: std::sync::Mutex<HashMap<String, PendingCode>>,
    /// The advertised `token_endpoint_auth_methods_supported` (`None`: absent).
    token_auth_methods: std::sync::Mutex<Option<Vec<String>>>,
    /// How the next ID tokens deviate from a correct one (tests of the
    /// relying party's checks).
    id_token_tamper: std::sync::Mutex<IdTokenTamper>,
    /// The nonce of the first ID token minted (for [`IdTokenTamper::ReplayNonce`]).
    first_nonce: std::sync::Mutex<Option<String>>,
}

/// A deliberate defect in the ID tokens the mock mints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdTokenTamper {
    /// A correct ID token.
    None,
    /// `aud` names another client.
    WrongAudience,
    /// No `nonce` claim.
    MissingNonce,
    /// A `nonce` the login never sent.
    WrongNonce,
    /// The nonce of the first login this IdP served (a replayed ID token's).
    ReplayNonce,
}

#[derive(Clone)]
struct PendingCode {
    client_id: String,
    redirect_uri: String,
    challenge: String,
    nonce: String,
    sub: String,
}

/// A running mock IdP. Stops when dropped.
pub struct MockIdp {
    shared: Arc<Shared>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MockIdp {
    /// Starts an IdP that issues tokens with `aud = audience` to the given
    /// `(client_id, client_secret)` pairs.
    pub fn start(audience: &str, clients: &[(&str, &str)]) -> Self {
        // port-owner: the server thread, until the IdP is dropped.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let shared = Arc::new(Shared {
            issuer: format!("http://127.0.0.1:{port}"),
            key: SigningKey::generate(KID),
            clients: clients
                .iter()
                .map(|(i, s)| (i.to_string(), s.to_string()))
                .collect(),
            audience: audience.to_string(),
            jwks_hits: AtomicUsize::new(0),
            login_user: std::sync::Mutex::new("alice".to_string()),
            id_token_ttl: std::sync::atomic::AtomicU64::new(300),
            codes: std::sync::Mutex::new(HashMap::new()),
            token_auth_methods: std::sync::Mutex::new(None),
            id_token_tamper: std::sync::Mutex::new(IdTokenTamper::None),
            first_nonce: std::sync::Mutex::new(None),
        });
        let app = axum::Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/jwks", get(jwks))
            .route("/token", post(token))
            .route("/authorize", get(authorize))
            .with_state(shared.clone());
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, app)
                    .with_graceful_shutdown(async {
                        let _ = rx.await;
                    })
                    .await
                    .unwrap();
            });
        });
        Self {
            shared,
            shutdown: Some(tx),
            thread: Some(thread),
        }
    }

    /// The issuer URL (also the `iss` of every token it mints).
    pub fn issuer(&self) -> &str {
        &self.shared.issuer
    }

    /// The client-credentials token endpoint.
    pub fn token_endpoint(&self) -> String {
        format!("{}/token", self.shared.issuer)
    }

    /// The user `/authorize` signs in (default `alice`).
    pub fn set_login_user(&self, sub: &str) {
        *self.shared.login_user.lock().unwrap() = sub.to_string();
    }

    /// The lifetime of the ID tokens it mints (default 300 s).
    pub fn set_id_token_ttl(&self, secs: u64) {
        self.shared.id_token_ttl.store(secs, Ordering::SeqCst);
    }

    /// Advertises (and enforces, for the authorization-code grant) these
    /// `token_endpoint_auth_methods_supported`.
    pub fn set_token_auth_methods(&self, methods: &[&str]) {
        *self.shared.token_auth_methods.lock().unwrap() =
            Some(methods.iter().map(|m| m.to_string()).collect());
    }

    /// Makes the ID tokens minted from now on defective in this way.
    pub fn set_id_token_tamper(&self, t: IdTokenTamper) {
        *self.shared.id_token_tamper.lock().unwrap() = t;
    }

    /// How many times `/jwks` was fetched.
    pub fn jwks_hits(&self) -> usize {
        self.shared.jwks_hits.load(Ordering::SeqCst)
    }

    /// Standard claims for `client_id`, valid for five minutes.
    pub fn claims_for(&self, client_id: &str) -> Value {
        json!({
            "iss": self.shared.issuer, "aud": self.shared.audience, "sub": client_id,
            "azp": client_id, "iat": now(), "exp": now() + 300,
        })
    }

    /// Mints a token with arbitrary claims, signed with the published key.
    pub fn mint(&self, claims: &Value) -> String {
        self.shared.key.sign(claims)
    }

    /// The `[[security.oidc]]` TOML block that trusts this IdP.
    pub fn oidc_toml(&self, name: &str, extra: &str) -> String {
        format!(
            "[[security.oidc]]\nname = \"{name}\"\nissuer = \"{}\"\naudiences = [\"{}\"]\n{extra}\n",
            self.shared.issuer, self.shared.audience
        )
    }

    /// Fetches an access token with the OAuth2 client-credentials grant, as
    /// an SDK with `CAMUNDA_AUTH_STRATEGY=OAUTH` does.
    pub async fn client_credentials(
        &self,
        http: &reqwest::Client,
        client_id: &str,
        client_secret: &str,
    ) -> Result<String, StatusCode> {
        // `.form` percent-encodes every field, so ids, secrets and audiences
        // containing reserved characters (`+`, `&`, `=`) round-trip intact.
        let params = [
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("audience", self.shared.audience.as_str()),
        ];
        let resp = http
            .post(self.token_endpoint())
            .form(&params)
            .send()
            .await
            .unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        if !status.is_success() {
            return Err(status);
        }
        let v: Value = resp.json().await.unwrap();
        assert_eq!(v["token_type"], "Bearer");
        Ok(v["access_token"].as_str().unwrap().to_string())
    }
}

impl Drop for MockIdp {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

async fn discovery(State(s): State<Arc<Shared>>) -> Json<Value> {
    let mut doc = json!({
        "issuer": s.issuer,
        "jwks_uri": format!("{}/jwks", s.issuer),
        "token_endpoint": format!("{}/token", s.issuer),
        "authorization_endpoint": format!("{}/authorize", s.issuer),
        "grant_types_supported": ["client_credentials", "authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "id_token_signing_alg_values_supported": ["ES256"],
    });
    if let Some(m) = s.token_auth_methods.lock().unwrap().clone() {
        doc["token_endpoint_auth_methods_supported"] = json!(m);
    }
    Json(doc)
}

async fn jwks(State(s): State<Arc<Shared>>) -> Json<Value> {
    s.jwks_hits.fetch_add(1, Ordering::SeqCst);
    Json(json!({ "keys": [s.key.jwk] }))
}

async fn token(
    State(s): State<Arc<Shared>>,
    headers: axum::http::HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> axum::response::Response {
    if form.get("grant_type").map(String::as_str) == Some("authorization_code") {
        return authorization_code(&s, &headers, &form);
    }
    if form.get("grant_type").map(String::as_str) != Some("client_credentials") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "unsupported_grant_type"})),
        )
            .into_response();
    }
    let id = form.get("client_id").cloned().unwrap_or_default();
    let secret = form.get("client_secret").cloned().unwrap_or_default();
    if s.clients.get(&id) != Some(&secret) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid_client"})),
        )
            .into_response();
    }
    let claims = json!({
        "iss": s.issuer, "aud": s.audience, "sub": id, "azp": id,
        "iat": now(), "exp": now() + 300,
    });
    Json(json!({
        "access_token": s.key.sign(&claims),
        "token_type": "Bearer",
        "expires_in": 300,
    }))
    .into_response()
}

async fn authorize(
    State(s): State<Arc<Shared>>,
    axum::extract::Query(q): axum::extract::Query<HashMap<String, String>>,
) -> axum::response::Response {
    let get = |k: &str| q.get(k).cloned().unwrap_or_default();
    if get("response_type") != "code" || get("code_challenge_method") != "S256" {
        return (StatusCode::BAD_REQUEST, "unsupported request").into_response();
    }
    let code = format!("code-{}", now_nanos());
    s.codes.lock().unwrap().insert(
        code.clone(),
        PendingCode {
            client_id: get("client_id"),
            redirect_uri: get("redirect_uri"),
            challenge: get("code_challenge"),
            nonce: get("nonce"),
            sub: s.login_user.lock().unwrap().clone(),
        },
    );
    let mut url = reqwest::Url::parse(&get("redirect_uri")).unwrap();
    url.query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", &get("state"));
    (
        StatusCode::FOUND,
        [(axum::http::header::LOCATION, url.to_string())],
    )
        .into_response()
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

/// The `(method, client_id, secret)` a confidential client presented:
/// `client_secret_basic` (form-urlencoded id and secret, RFC 6749 2.3.1) or
/// `client_secret_post`. `None` when it presented none, or both.
fn client_auth(
    headers: &axum::http::HeaderMap,
    form: &HashMap<String, String>,
) -> Option<(&'static str, String, String)> {
    let basic = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b).ok())
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|cred| {
            let (id, secret) = cred.split_once(':')?;
            let dec = |s: &str| {
                let b = s.as_bytes();
                let mut out = Vec::with_capacity(b.len());
                let mut i = 0;
                while i < b.len() {
                    match b[i] {
                        b'%' => {
                            out.push(u8::from_str_radix(s.get(i + 1..i + 3)?, 16).ok()?);
                            i += 3;
                        }
                        b'+' => {
                            out.push(b' ');
                            i += 1;
                        }
                        c => {
                            out.push(c);
                            i += 1;
                        }
                    }
                }
                String::from_utf8(out).ok()
            };
            Some(("client_secret_basic", dec(id)?, dec(secret)?))
        });
    let post = form.get("client_secret").map(|secret| {
        (
            "client_secret_post",
            form.get("client_id").cloned().unwrap_or_default(),
            secret.clone(),
        )
    });
    match (basic, post) {
        (Some(b), None) => Some(b),
        (None, Some(p)) => Some(p),
        _ => None,
    }
}

fn authorization_code(
    s: &Shared,
    headers: &axum::http::HeaderMap,
    form: &HashMap<String, String>,
) -> axum::response::Response {
    use sha2::Digest as _;
    let get = |k: &str| form.get(k).cloned().unwrap_or_default();
    let bad = || {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response()
    };
    let Some(p) = s.codes.lock().unwrap().remove(&get("code")) else {
        return bad();
    };
    let challenge = URL_SAFE_NO_PAD.encode(sha2::Sha256::digest(get("code_verifier").as_bytes()));
    if p.client_id != get("client_id")
        || p.redirect_uri != get("redirect_uri")
        || p.challenge != challenge
    {
        return bad();
    }
    let allowed = s
        .token_auth_methods
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| vec!["client_secret_basic".to_string()]);
    if let Some(secret) = s.clients.get(&p.client_id)
        && !client_auth(headers, form).is_some_and(|(method, id, presented)| {
            allowed.iter().any(|m| m == method) && id == p.client_id && &presented == secret
        })
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid_client"})),
        )
            .into_response();
    }
    let ttl = s.id_token_ttl.load(Ordering::SeqCst);
    let first = s
        .first_nonce
        .lock()
        .unwrap()
        .get_or_insert_with(|| p.nonce.clone())
        .clone();
    let mut claims = json!({
        "iss": s.issuer, "aud": p.client_id, "sub": p.sub, "nonce": p.nonce,
        "iat": now(), "exp": now() + ttl, "name": "Alice Example",
    });
    match *s.id_token_tamper.lock().unwrap() {
        IdTokenTamper::None => {}
        IdTokenTamper::WrongAudience => claims["aud"] = json!("another-client"),
        IdTokenTamper::MissingNonce => {
            claims.as_object_mut().unwrap().remove("nonce");
        }
        IdTokenTamper::WrongNonce => claims["nonce"] = json!("not-the-login-nonce"),
        IdTokenTamper::ReplayNonce => claims["nonce"] = json!(first),
    }
    let id_token = s.key.sign(&claims);
    Json(json!({
        "access_token": s.key.sign(&json!({
            "iss": s.issuer, "aud": s.audience, "sub": p.sub, "iat": now(), "exp": now() + ttl,
        })),
        "id_token": id_token,
        "token_type": "Bearer",
        "expires_in": ttl,
    }))
    .into_response()
}
