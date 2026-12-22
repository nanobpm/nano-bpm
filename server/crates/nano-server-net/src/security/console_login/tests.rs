use axum::body::Body;
use axum::http::Request;
use tower::ServiceExt as _;

use super::*;
use crate::security::basic::UsersFile;

const PW: &str = "correct horse battery staple";

fn login_with_basic() -> Arc<ConsoleLogin> {
    let hash = super::super::basic::hash_secret(PW).unwrap();
    let users = format!("[[user]]\nusername = \"alice\"\nhash = \"{hash}\"\n");
    let store = Arc::new(UsersFile::parse(users.as_bytes()).unwrap());
    let basic = Arc::new(BasicProvider::new(store).unwrap());
    ConsoleLogin::from_config(&SecurityConfig::default(), Some(basic), None, &[])
        .unwrap()
        .unwrap()
}

#[test]
fn nothing_to_sign_in_with_means_no_login() {
    assert!(
        ConsoleLogin::from_config(&SecurityConfig::default(), None, None, &[])
            .unwrap()
            .is_none()
    );
}

#[test]
fn return_targets_stay_on_the_console() {
    for ok in ["/console", "/console/", "/console/instances/1?tab=vars#x"] {
        assert_eq!(sanitize_return(Some(ok)), ok);
    }
    for bad in [
        "https://evil.example/console/",
        "//evil.example/console",
        "/console//evil.example",
        "/console\\..\\x",
        "/consolex",
        "/v2/topology",
        "/console/auth/logout",
        "/console/\nx",
        "/console/api/config/ide",
        "/console/api",
        "/console/API/config/ide",
        "/console/app-view/Workforce/app/",
        "/console/app-view",
        "/console/./api/config/ide",
        "/console/x/../api/config/ide",
        "/console/%61pi/config/ide",
        "/console/%2e%2e/console/api",
        "",
    ] {
        assert_eq!(sanitize_return(Some(bad)), DEFAULT_RETURN, "{bad:?}");
    }
    assert_eq!(sanitize_return(None), DEFAULT_RETURN);
}

#[test]
fn pkce_matches_rfc_7636_appendix_b() {
    assert_eq!(
        pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
        "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
    );
}

#[test]
fn redirect_uri_follows_the_host() {
    let h = |host: &str| {
        let mut m = HeaderMap::new();
        m.insert(header::HOST, host.parse().unwrap());
        default_redirect_uri(&m, None, &[])
    };
    assert_eq!(
        h("localhost:8080").as_deref(),
        Some("http://localhost:8080/console/auth/oidc/callback")
    );
    assert_eq!(
        h("[::1]:8080").as_deref(),
        Some("http://[::1]:8080/console/auth/oidc/callback")
    );
    assert_eq!(
        h("nano.example.com").as_deref(),
        Some("https://nano.example.com/console/auth/oidc/callback")
    );
    assert_eq!(h("user@evil.example"), None);
    assert_eq!(default_redirect_uri(&HeaderMap::new(), None, &[]), None);
}

/// #3325: a TLS-terminating proxy in `NANOBPM_TRUSTED_PROXIES` that serves
/// `https://localhost:<port>` gets an `https` redirect URI; the same header
/// from an untrusted peer (or no peer) is ignored.
#[test]
fn redirect_uri_honours_a_trusted_proxys_forwarded_proto() {
    let proxy: std::net::IpAddr = "10.0.0.9".parse().unwrap();
    let mapped: std::net::IpAddr = "::ffff:10.0.0.9".parse().unwrap();
    let h = |host: &str, proto: &str, peer: Option<std::net::IpAddr>| {
        let mut m = HeaderMap::new();
        m.insert(header::HOST, host.parse().unwrap());
        m.insert("x-forwarded-proto", proto.parse().unwrap());
        default_redirect_uri(&m, peer, &[proxy])
    };
    assert_eq!(
        h("localhost:8443", "https", Some(proxy)).as_deref(),
        Some("https://localhost:8443/console/auth/oidc/callback")
    );
    assert_eq!(
        h("localhost:8443", "HTTPS, http", Some(mapped)).as_deref(),
        Some("https://localhost:8443/console/auth/oidc/callback")
    );
    assert_eq!(
        h("nano.example.com", "http", Some(proxy)).as_deref(),
        Some("http://nano.example.com/console/auth/oidc/callback")
    );
    // Untrusted or unknown peer: the header is ignored.
    let other: std::net::IpAddr = "10.0.0.7".parse().unwrap();
    assert_eq!(
        h("localhost:8443", "https", Some(other)).as_deref(),
        Some("http://localhost:8443/console/auth/oidc/callback")
    );
    assert_eq!(
        h("localhost:8443", "https", None).as_deref(),
        Some("http://localhost:8443/console/auth/oidc/callback")
    );
    // A trusted proxy reporting a non-HTTP scheme falls back to the default.
    assert_eq!(
        h("localhost:8443", "ftp", Some(proxy)).as_deref(),
        Some("http://localhost:8443/console/auth/oidc/callback")
    );
}

#[test]
fn login_page_escapes_its_inputs() {
    let login = login_with_basic();
    let page = login_page_html(&login, "/console/\"><script>", Some("<b>"));
    assert!(
        !page.contains("<script>") && !page.contains("<b>"),
        "{page}"
    );
    assert!(page.contains("name=\"password\""));
    assert!(
        !page.contains("oidc/start"),
        "no OIDC issuer: no OIDC button"
    );
}

async fn send(app: &axum::Router, req: Request<Body>) -> Response {
    app.clone().oneshot(req).await.unwrap()
}

fn form(body: &str, site: &str) -> Request<Body> {
    Request::post(LOGIN_PATH)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header("sec-fetch-site", site)
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn set_cookie(resp: &Response) -> Option<String> {
    resp.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .find(|c| c.starts_with(SESSION_COOKIE))
        .map(str::to_string)
}

#[tokio::test]
async fn basic_form_login_and_logout() {
    let login = login_with_basic();
    let app = router(Arc::clone(&login));

    let r = send(
        &app,
        form(
            "username=alice&password=wrong&return=%2Fconsole%2F",
            "same-origin",
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(set_cookie(&r).is_none());
    assert!(login.sessions.is_empty());

    let body = format!(
        "username=alice&password={}&return=%2Fconsole%2Finstances",
        query_encode(PW)
    );
    let r = send(&app, form(&body, "cross-site")).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN, "login CSRF refused");
    assert!(login.sessions.is_empty());

    let r = send(&app, form(&body, "same-origin")).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert_eq!(r.headers()[header::LOCATION], "/console/instances");
    let cookie = set_cookie(&r).unwrap();
    for attr in ["HttpOnly", "Secure", "SameSite=Lax", "Path=/"] {
        assert!(cookie.contains(attr), "{cookie}");
    }
    let id = cookie
        .split(';')
        .next()
        .and_then(|kv| kv.split_once('='))
        .map(|(_, v)| v.to_string())
        .unwrap();
    let p = login.sessions.lookup(&id).unwrap();
    assert_eq!(p.qualified_id(), "basic:alice");

    // Signed in: the login page sends the browser on.
    let r = send(
        &app,
        Request::get("/console/auth/login?return=%2Fconsole%2Fx")
            .header(header::COOKIE, format!("{SESSION_COOKIE}={id}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("url=/console/x"));

    let r = send(
        &app,
        Request::post("/console/auth/logout")
            .header(header::COOKIE, format!("{SESSION_COOKIE}={id}"))
            .header(header::ACCEPT, "application/json")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    assert!(set_cookie(&r).unwrap().contains("Max-Age=0"));
    assert!(login.sessions.lookup(&id).is_none(), "session ended");
}

#[tokio::test]
async fn config_reports_the_sign_in_methods() {
    let app = router(login_with_basic());
    let r = send(
        &app,
        Request::get("/console/auth/config")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["basic"], true);
    assert_eq!(v["oidc"], serde_json::Value::Null);
}

#[tokio::test]
async fn session_endpoint_reports_the_signed_in_user() {
    let login = login_with_basic();
    let app = router(login.clone());
    let get = |cookie: Option<String>| {
        let mut b = Request::get(SESSION_PATH);
        if let Some(c) = cookie {
            b = b.header("cookie", c);
        }
        b.body(Body::empty()).unwrap()
    };
    let r = send(&app, get(None)).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "no session");
    let alice =
        crate::security::Principal::new("alice", crate::security::PrincipalKind::User, "basic");
    let n = login.sessions().create(alice, None).unwrap();
    let cookie = format!("{SESSION_COOKIE}={}", n.id);
    let r = send(&app, get(Some(cookie.clone()))).await;
    assert_eq!(r.status(), StatusCode::OK);
    let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["username"], "alice");
    assert_eq!(v["canLogout"], true);
    // Gate-exempt, so it checks provenance itself: a cross-site or untrusted
    // same-site request never learns who is signed in.
    for site in ["cross-site", "same-site"] {
        let r = send(
            &app,
            Request::get(SESSION_PATH)
                .header("cookie", cookie.clone())
                .header("sec-fetch-site", site)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN, "{site}");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    }
    let r = send(
        &app,
        Request::get(SESSION_PATH)
            .header("cookie", cookie.clone())
            .header("sec-fetch-site", "same-origin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK, "same-origin");
    login.sessions().remove(&n.id);
    let r = send(&app, get(Some(cookie))).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "after logout");
}

#[tokio::test]
async fn login_redirect_captures_the_session_before_the_gate() {
    use crate::security::session::SessionHandle;
    async fn handle_of(h: Option<axum::Extension<SessionHandle>>) -> Response {
        match h {
            Some(axum::Extension(h)) => h.principal().id.clone().into_response(),
            None => StatusCode::NO_CONTENT.into_response(),
        }
    }
    let login = login_with_basic();
    let app = apply_login_redirect(
        axum::Router::new().route("/x", axum::routing::get(handle_of)),
        login.clone(),
        true,
    );
    let alice =
        crate::security::Principal::new("alice", crate::security::PrincipalKind::User, "basic");
    let n = login.sessions().create(alice, None).unwrap();
    let get = |c: &str| {
        Request::get("/x")
            .header("cookie", format!("{SESSION_COOKIE}={c}"))
            .body(Body::empty())
            .unwrap()
    };
    let r = send(&app, get(&n.id)).await;
    assert_eq!(r.status(), StatusCode::OK, "live session: a handle");
    let r = send(&app, get("forged")).await;
    assert_eq!(r.status(), StatusCode::NO_CONTENT, "unknown cookie: none");
}

#[test]
fn token_endpoint_auth_follows_the_provider() {
    assert_eq!(token_auth_for(None), TokenAuth::Basic, "spec default");
    assert_eq!(token_auth_for(Some(&[])), TokenAuth::Basic);
    assert_eq!(
        token_auth_for(Some(&["client_secret_post", "client_secret_basic"])),
        TokenAuth::Basic
    );
    assert_eq!(
        token_auth_for(Some(&["client_secret_post"])),
        TokenAuth::Post
    );
    assert_eq!(token_auth_for(Some(&["private_key_jwt"])), TokenAuth::Basic);
    assert_eq!(form_encode("a b/c:d+e"), "a%20b%2Fc%3Ad%2Be");
}

#[test]
fn proxied_apps_never_see_gateway_cookies() {
    let mut h = HeaderMap::new();
    h.append(
        "cookie",
        format!("{SESSION_COOKIE}=s; a=1 ; {LOGIN_BINDING_COOKIE}=b")
            .parse()
            .unwrap(),
    );
    h.append("cookie", "b=2".parse().unwrap());
    assert_eq!(app_cookie_header(&h).as_deref(), Some("a=1; b=2"));
    let mut only = HeaderMap::new();
    only.insert("cookie", format!("{SESSION_COOKIE}=s").parse().unwrap());
    assert_eq!(app_cookie_header(&only), None);
    assert_eq!(app_cookie_header(&HeaderMap::new()), None);
}

#[tokio::test]
async fn oidc_routes_without_an_issuer_are_not_found() {
    let app = router(login_with_basic());
    for uri in [
        "/console/auth/oidc/start",
        "/console/auth/oidc/callback?code=x&state=y",
    ] {
        let r = send(&app, Request::get(uri).body(Body::empty()).unwrap()).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{uri}");
    }
}

#[tokio::test]
async fn signed_out_browser_is_sent_to_the_login_page() {
    async fn deny() -> Response {
        let mut r = StatusCode::UNAUTHORIZED.into_response();
        r.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"nano\""),
        );
        r
    }
    let app = apply_login_redirect(
        axum::Router::new()
            .route("/console/{*rest}", axum::routing::get(deny))
            .route("/v2/topology", axum::routing::get(deny)),
        login_with_basic(),
        true,
    );
    let nav = |uri: &str| {
        Request::get(uri)
            .header("sec-fetch-mode", "navigate")
            .body(Body::empty())
            .unwrap()
    };
    let r = send(&app, nav("/console/instances?x=1")).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        r.headers()[header::LOCATION],
        "/console/auth/login?return=/console/instances%3Fx%3D1"
    );
    // A browser fetch to the API: a 401 without the Basic prompt.
    let r = send(
        &app,
        Request::get("/console/api/x")
            .header("sec-fetch-mode", "cors")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(r.headers().get(header::WWW_AUTHENTICATE).is_none());
    // A native client keeps the challenge.
    let r = send(
        &app,
        Request::get("/v2/topology").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(r.headers().get(header::WWW_AUTHENTICATE).is_some());
}

#[test]
fn pending_logins_are_single_use_and_expire() {
    let login = login_with_basic();
    let p = |created| Pending {
        verifier: "v".into(),
        nonce: "n".into(),
        binding: binding_digest("b"),
        redirect_uri: "http://localhost/cb".into(),
        return_to: DEFAULT_RETURN.into(),
        created,
    };
    let now = now_secs();
    login.put_pending("s1".into(), p(now));
    assert!(login.take_pending("s1", now).is_some());
    assert!(login.take_pending("s1", now).is_none(), "single use");
    login.put_pending("s2".into(), p(now));
    assert!(
        login.take_pending("s2", now + PENDING_TTL_SECS).is_none(),
        "expired"
    );
}

/// #2706: concurrent logins against a down IdP share one discovery request,
/// and a failure is answered from memory for [`DISCOVERY_BACKOFF`] instead of
/// opening a new outbound connection per unauthenticated request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_is_single_flight_and_backs_off_after_failure() {
    use std::io::{Read as _, Write as _};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let issuer = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    std::thread::spawn(move || {
        for s in listener.incoming() {
            let Ok(mut s) = s else { return };
            h.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(200));
            let mut buf = [0u8; 4096];
            let _ = s.read(&mut buf);
            let _ = s.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
            );
        }
    });
    let login: ConsoleLoginSection =
        serde_json::from_value(serde_json::json!({"client-id": "console"})).unwrap();
    let oidc = Arc::new(OidcLogin {
        provider: Arc::new(OidcProvider::with_sources(Vec::new())),
        name: "idp".into(),
        issuer,
        section: login,
        endpoints: Mutex::new(None),
        discovery: tokio::sync::Mutex::new(None),
    });
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let o = oidc.clone();
        tasks.push(tokio::spawn(async move { o.endpoints().await }));
    }
    for t in tasks {
        assert!(t.await.unwrap().is_err());
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1, "one discovery for 8 logins");
    assert!(oidc.endpoints().await.is_err());
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "backed off after the failure"
    );
}

/// #2854: a proxied app's response must never set, overwrite or clear a
/// gateway cookie (session fixation / forced logout on the console origin).
#[test]
fn app_responses_cannot_set_gateway_cookies() {
    for v in [
        "__Host-nano_session=; Path=/; Max-Age=0; Secure; HttpOnly",
        "__Host-nano_session=attacker; Path=/; Secure",
        "__host-NANO_SESSION=x; Path=/; Secure",
        " __Host-nano_login =x",
        "nano_app=x; Path=/console/app-view/other/",
        "__Host-nano_app=x; Path=/; Secure",
        "__Host-nano_session",
    ] {
        assert!(sets_gateway_cookie(v.as_bytes()), "{v} must be dropped");
    }
    assert!(sets_gateway_cookie(b"\xff=x"), "unreadable fails closed");
    for v in ["theme=dark; Path=/", "nano_session=x", "app_nano_app=1"] {
        assert!(!sets_gateway_cookie(v.as_bytes()), "{v} is the app's own");
    }
}

/// Review #3371 (round 4): request logging (`DEBUG_REST`) never prints the
/// query or bodies of auth routes, which carry handoff handles and tokens,
/// OIDC codes and passwords; other routes are logged in full.
#[test]
fn auth_routes_are_logged_without_query_or_bodies() {
    let uri: axum::http::Uri = "/console/auth/app-handoff/acme/begin?h=secret&next=%2Fx"
        .parse()
        .unwrap();
    let (shown, bodies) = loggable_request(&uri);
    assert_eq!(shown, "/console/auth/app-handoff/acme/begin?<redacted>");
    assert!(!bodies);
    let uri: axum::http::Uri = "/console/auth/app-handoff/acme/redeem".parse().unwrap();
    assert_eq!(
        loggable_request(&uri),
        ("/console/auth/app-handoff/acme/redeem".to_string(), false)
    );
    let uri: axum::http::Uri = "/v2/topology?x=1".parse().unwrap();
    assert_eq!(
        loggable_request(&uri),
        ("/v2/topology?x=1".to_string(), true)
    );
}
