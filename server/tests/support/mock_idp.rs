//! In-process mock OIDC identity provider for the OIDC tests (epic #2533).
//!
//! Serves, on `127.0.0.1:<ephemeral>`:
//! - `GET /.well-known/openid-configuration` (issuer, `jwks_uri`, `token_endpoint`);
//! - `GET /jwks` (one ES256 key, counted in [`MockIdp::jwks_hits`]);
//! - `POST /token`: the OAuth2 client-credentials grant, form encoded
//!   (`grant_type`, `client_id`, `client_secret`, optional `audience`), exactly
//!   what a Camunda SDK sends with `CAMUNDA_AUTH_STRATEGY=OAUTH`.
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
        });
        let app = axum::Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/jwks", get(jwks))
            .route("/token", post(token))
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
    Json(json!({
        "issuer": s.issuer,
        "jwks_uri": format!("{}/jwks", s.issuer),
        "token_endpoint": format!("{}/token", s.issuer),
        "grant_types_supported": ["client_credentials"],
        "id_token_signing_alg_values_supported": ["ES256"],
    }))
}

async fn jwks(State(s): State<Arc<Shared>>) -> Json<Value> {
    s.jwks_hits.fetch_add(1, Ordering::SeqCst);
    Json(json!({ "keys": [s.key.jwk] }))
}

async fn token(
    State(s): State<Arc<Shared>>,
    Form(form): Form<HashMap<String, String>>,
) -> axum::response::Response {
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
