//! Console login over the real gateway (#2706): the OIDC authorization-code
//! flow with PKCE against the mock IdP, the Basic login form, the session
//! cookie carrying the user's principal to `/v2/authentication/me`, logout,
//! and expiry with the ID token.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

#[allow(
    unused_imports,
    reason = "support re-exports helpers this harness does not use"
)]
mod support;

use std::path::Path;

use nano_server_net::security::basic::hash_secret;
use support::mock_idp::{IdTokenTamper, MockIdp};
use support::security_parity::{Gateway, ServerCfg};

const AUD: &str = "nano-api";
const CLIENT: &str = "nano-console";
const SESSION: &str = "__Host-nano_session";
const BINDING: &str = "__Host-nano_login";

fn http() -> reqwest::Client {
    nano_tls::reqwest_client_builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap()
}

fn cfg(toml: String) -> ServerCfg {
    ServerCfg {
        env: vec![],
        config_toml: Some(toml),
    }
}

/// The `name=value` of cookie `name` set by `resp`.
fn set_cookie(resp: &reqwest::Response, name: &str) -> Option<String> {
    resp.headers()
        .get_all("set-cookie")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|c| c.starts_with(&format!("{name}=")))
        .map(|c| c.split(';').next().unwrap().to_string())
}

fn location(resp: &reqwest::Response) -> String {
    resp.headers()["location"].to_str().unwrap().to_string()
}

/// Same-origin browser fetch of `path` with `cookie`.
async fn get(http: &reqwest::Client, base: &str, path: &str, cookie: &str) -> reqwest::Response {
    http.get(format!("{base}{path}"))
        .header("cookie", cookie)
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", "cors")
        .send()
        .await
        .unwrap()
}

/// Runs the OIDC login: start → IdP → callback. Returns the callback response.
async fn oidc_login(
    http: &reqwest::Client,
    base: &str,
    with_binding: bool,
) -> (reqwest::Response, String) {
    let r = http
        .get(format!(
            "{base}/console/auth/oidc/start?return=%2Fconsole%2Finstances"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 302, "start");
    let binding = set_cookie(&r, BINDING).unwrap();
    let authorize = location(&r);
    assert!(
        authorize.contains("code_challenge_method=S256"),
        "{authorize}"
    );
    assert!(authorize.contains("nonce="), "{authorize}");
    assert!(!authorize.contains("code_verifier"), "{authorize}");
    let r = http.get(&authorize).send().await.unwrap();
    assert_eq!(r.status(), 302, "authorize");
    let callback = location(&r);
    assert!(
        callback.starts_with(&format!("{base}/console/auth/oidc/callback?")),
        "{callback}"
    );
    let mut req = http.get(&callback).header("sec-fetch-site", "cross-site");
    if with_binding {
        req = req.header("cookie", binding);
    }
    (req.send().await.unwrap(), callback)
}

#[tokio::test(flavor = "multi_thread")]
async fn oidc_login_carries_the_user_principal_and_logout_ends_it() {
    let idp = MockIdp::start(AUD, &[]);
    idp.set_login_user("alice");
    let toml = format!(
        "[security]\nproviders = [\"oidc\"]\n{}\n[security.oidc.console-login]\nclient-id = \"{CLIENT}\"\n",
        idp.oidc_toml("idp", "")
    );
    // `block_in_place`: the gateway's parent-death signal tracks this thread.
    let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
    let http = http();
    let base = format!("http://127.0.0.1:{}", gw.port);

    // Signed out: the API is closed and a console page sends the browser to
    // the login page, without a Basic prompt.
    let r = get(&http, &base, "/v2/authentication/me", "").await;
    assert_eq!(r.status(), 401);
    let r = http
        .get(format!("{base}/console/instances"))
        .header("sec-fetch-mode", "navigate")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 303);
    assert_eq!(
        location(&r),
        "/console/auth/login?return=/console/instances"
    );
    let r = http
        .get(format!("{base}/console/auth/login"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let page = r.text().await.unwrap();
    assert!(page.contains("Sign in with idp"), "{page}");
    assert!(
        !page.contains("type=\"password\""),
        "no basic: no password form"
    );

    let (r, callback) = oidc_login(&http, &base, true).await;
    assert_eq!(r.status(), 200, "callback");
    let session = set_cookie(&r, SESSION).unwrap();
    let raw = r
        .headers()
        .get_all("set-cookie")
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|c| c.starts_with(SESSION))
        .unwrap();
    for attr in ["HttpOnly", "Secure", "SameSite=Lax", "Path=/"] {
        assert!(raw.contains(attr), "{raw}");
    }
    let max_age: u64 = raw
        .split("Max-Age=")
        .nth(1)
        .and_then(|v| v.split(';').next())
        .unwrap()
        .parse()
        .unwrap();
    assert!(max_age <= 300, "session ends with the ID token: {max_age}");
    let body = r.text().await.unwrap();
    assert!(body.contains("/console/instances"), "{body}");

    // The session is the user: /v2/authentication/me names them.
    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 200);
    let me: serde_json::Value = r.json().await.unwrap();
    assert_eq!(me["username"], "oidc:idp:alice", "{me}");
    assert_eq!(me["canLogout"], true, "{me}");
    let r = get(&http, &base, "/v2/topology", &session).await;
    assert_eq!(r.status(), 200);

    // The cookie is refused from another site.
    let r = http
        .get(format!("{base}/v2/topology"))
        .header("cookie", &session)
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // The code and state are single use.
    let r = http.get(&callback).send().await.unwrap();
    assert_eq!(r.status(), 400, "replayed callback");

    // A callback in a browser that did not start the login is refused.
    let (r, _) = oidc_login(&http, &base, false).await;
    assert_eq!(r.status(), 400, "unbound callback");
    assert!(set_cookie(&r, SESSION).is_none());

    // Logout ends the session server-side.
    let r = http
        .post(format!("{base}/console/auth/logout"))
        .header("cookie", &session)
        .header("sec-fetch-site", "same-origin")
        .header("accept", "application/json")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 204);
    assert_eq!(
        set_cookie(&r, SESSION).as_deref(),
        Some(&*format!("{SESSION}="))
    );
    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 401, "the old cookie no longer works");
}

#[tokio::test(flavor = "multi_thread")]
async fn oidc_session_expires_with_the_id_token() {
    let idp = MockIdp::start(AUD, &[]);
    idp.set_id_token_ttl(2);
    let toml = format!(
        "[security]\nproviders = [\"oidc\"]\n{}\n[security.oidc.console-login]\nclient-id = \"{CLIENT}\"\n",
        idp.oidc_toml("idp", "")
    );
    let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
    let http = http();
    let base = format!("http://127.0.0.1:{}", gw.port);
    let (r, _) = oidc_login(&http, &base, true).await;
    assert_eq!(r.status(), 200);
    let session = set_cookie(&r, SESSION).unwrap();
    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 200);
    let mut ws = falcon_with(gw.port, &session).await;
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 401, "expired with the token");
    assert_socket_ends(&mut ws).await;
    // An expired session on a console page goes back to the login page,
    // keeping where the user was.
    let r = http
        .get(format!("{base}/console/instances?x=1"))
        .header("cookie", &session)
        .header("sec-fetch-site", "same-origin")
        .header("sec-fetch-mode", "navigate")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 303, "expired session: back to login");
    assert_eq!(
        location(&r),
        "/console/auth/login?return=/console/instances%3Fx%3D1"
    );
}

/// The ID token the callback receives must be for this client (`aud`) and
/// carry the nonce this login sent: a wrong audience, a missing or foreign
/// nonce, and a nonce replayed from an earlier login are each refused with
/// `401` and no session cookie.
#[tokio::test(flavor = "multi_thread")]
async fn oidc_login_rejects_wrong_audience_and_bad_or_replayed_nonce() {
    let idp = MockIdp::start(AUD, &[]);
    let toml = format!(
        "[security]\nproviders = [\"oidc\"]\n{}\n[security.oidc.console-login]\nclient-id = \"{CLIENT}\"\n",
        idp.oidc_toml("idp", "")
    );
    let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
    let http = http();
    let base = format!("http://127.0.0.1:{}", gw.port);
    // A correct first login: its nonce is the one replayed below.
    let (r, _) = oidc_login(&http, &base, true).await;
    assert_eq!(r.status(), 200, "control login");
    assert!(set_cookie(&r, SESSION).is_some());
    for tamper in [
        IdTokenTamper::WrongAudience,
        IdTokenTamper::MissingNonce,
        IdTokenTamper::WrongNonce,
        IdTokenTamper::ReplayNonce,
    ] {
        idp.set_id_token_tamper(tamper.clone());
        let (r, _) = oidc_login(&http, &base, true).await;
        assert_eq!(r.status(), 401, "{tamper:?}");
        assert!(set_cookie(&r, SESSION).is_none(), "{tamper:?}: no session");
    }
    // The checks are what refused them: a correct token still signs in.
    idp.set_id_token_tamper(IdTokenTamper::None);
    let (r, _) = oidc_login(&http, &base, true).await;
    assert_eq!(r.status(), 200, "control login after");
}

/// A confidential client authenticates at the token endpoint the way the
/// provider advertises: `client_secret_basic` by default (discovery silent),
/// `client_secret_post` when that is all it supports. The mock IdP rejects
/// any other method with `invalid_client`.
#[tokio::test(flavor = "multi_thread")]
async fn confidential_client_uses_the_advertised_token_auth_method() {
    // A secret with characters RFC 6749 2.3.1 form-encodes for Basic.
    const SECRET: &str = "s3cret:/+ &=";
    for methods in [
        None,
        Some(&["client_secret_post"][..]),
        Some(&["client_secret_basic"][..]),
    ] {
        let idp = MockIdp::start(AUD, &[(CLIENT, SECRET)]);
        if let Some(m) = methods {
            idp.set_token_auth_methods(m);
        }
        let toml = format!(
            "[security]\nproviders = [\"oidc\"]\n{}\n[security.oidc.console-login]\nclient-id = \"{CLIENT}\"\nclient-secret = {SECRET:?}\n",
            idp.oidc_toml("idp", "")
        );
        let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
        let http = http();
        let base = format!("http://127.0.0.1:{}", gw.port);
        let (r, _) = oidc_login(&http, &base, true).await;
        assert_eq!(r.status(), 200, "{methods:?}");
        let session = set_cookie(&r, SESSION).unwrap();
        let r = get(&http, &base, "/v2/authentication/me", &session).await;
        assert_eq!(r.status(), 200, "{methods:?}");
    }
}

fn write_users(path: &Path) {
    let users = format!(
        "[[user]]\nusername = \"alice\"\nhash = \"{}\"\n",
        hash_secret("alice-password").unwrap()
    );
    std::fs::write(path, users).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn basic_form_login_and_logout() {
    let dir = tempfile::tempdir().unwrap();
    let users = dir.path().join("users.toml");
    write_users(&users);
    let toml = format!(
        "[security]\nproviders = [\"basic\"]\n\n[security.basic]\nfile = {:?}\n",
        users.display().to_string()
    );
    let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
    let http = http();
    let base = format!("http://127.0.0.1:{}", gw.port);

    // A browser 401 never carries the Basic challenge (no browser prompt);
    // a native client still gets it.
    let r = get(&http, &base, "/v2/topology", "").await;
    assert_eq!(r.status(), 401);
    let basic_challenge = |r: &reqwest::Response| {
        r.headers()
            .get_all("www-authenticate")
            .iter()
            .any(|v| v.to_str().unwrap().starts_with("Basic"))
    };
    assert!(!basic_challenge(&r), "{:?}", r.headers());
    let r = http
        .get(format!("{base}/v2/topology"))
        .send()
        .await
        .unwrap();
    assert!(basic_challenge(&r));

    let login = |password: &'static str| {
        http.post(format!("{base}/console/auth/login"))
            .header("sec-fetch-site", "same-origin")
            .form(&[
                ("username", "alice"),
                ("password", password),
                ("return", "/console/"),
            ])
            .send()
    };
    let r = login("wrong").await.unwrap();
    assert_eq!(r.status(), 401);
    assert!(set_cookie(&r, SESSION).is_none());
    let r = login("alice-password").await.unwrap();
    assert_eq!(r.status(), 303);
    assert_eq!(location(&r), "/console/");
    let session = set_cookie(&r, SESSION).unwrap();

    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 200);
    let me: serde_json::Value = r.json().await.unwrap();
    assert_eq!(me["username"], "alice", "{me}");
    assert_eq!(me["canLogout"], true);

    // The standalone-compatible session endpoint reports the same user.
    let r = get(&http, &base, "/console/auth/session", &session).await;
    assert_eq!(r.status(), 200);
    let me: serde_json::Value = r.json().await.unwrap();
    assert_eq!(me["username"], "alice", "{me}");

    // A Falcon socket opened with the session (#2706) ends at logout.
    let mut ws = falcon_with(gw.port, &session).await;

    let r = http
        .post(format!("{base}/console/auth/logout"))
        .header("cookie", &session)
        .header("sec-fetch-site", "same-origin")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 303);
    assert_eq!(location(&r), "/console/auth/login");
    let r = get(&http, &base, "/v2/authentication/me", &session).await;
    assert_eq!(r.status(), 401);
    let r = get(&http, &base, "/console/auth/session", &session).await;
    assert_eq!(r.status(), 401);
    assert_socket_ends(&mut ws).await;
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Opens `/falcon` with the session `cookie` and reads its welcome frame.
async fn falcon_with(port: u16, cookie: &str) -> Ws {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    let mut req = format!("ws://127.0.0.1:{port}/falcon")
        .into_client_request()
        .unwrap();
    req.headers_mut().insert("cookie", cookie.parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), ws.next())
        .await
        .unwrap();
    assert!(matches!(first, Some(Ok(_))), "{first:?}");
    ws
}

/// The idle socket is closed by the server once its session is gone.
async fn assert_socket_ends(ws: &mut Ws) {
    use futures_util::StreamExt as _;
    let ended = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            match ws.next().await {
                None | Some(Err(_)) => return,
                Some(Ok(tokio_tungstenite::tungstenite::Message::Close(_))) => return,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the socket outlived its session");
}

/// No login provider: loopback stays as it was, and there are no login routes.
#[tokio::test(flavor = "multi_thread")]
async fn loopback_is_unchanged_without_a_login_provider() {
    let gw = tokio::task::block_in_place(|| {
        Gateway::boot(&ServerCfg {
            env: vec![],
            config_toml: None,
        })
    });
    let http = http();
    let base = format!("http://127.0.0.1:{}", gw.port);
    let r = http
        .get(format!("{base}/v2/authentication/me"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let me: serde_json::Value = r.json().await.unwrap();
    assert_eq!(me["canLogout"], false);
    let r = http
        .get(format!("{base}/console/auth/config"))
        .send()
        .await
        .unwrap();
    // Without login the path answers an explicit `loginEnabled: false`
    // (#2854), so the console never mistakes a proxy's 404 for "no login".
    assert_eq!(r.status(), 200);
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body, serde_json::json!({ "loginEnabled": false }));
}
