use axum::body::Body;
use axum::http::Request;
use tower::ServiceExt as _;

use super::*;
use crate::security::basic::{BasicProvider, UsersFile};
use crate::security::chain::ProviderChain;
use crate::security::config::SecurityConfig;
use crate::security::console_login::{self, ConsoleLogin};
use crate::security::gate::{ChainGate, apply_gate};
use crate::security::loopback::ExemptPaths;
use crate::security::{PrincipalKind, session};

const APP_HOST: &str = "apps.example.com";
const CONSOLE_HOST: &str = "console.example.com";

fn alice() -> Principal {
    Principal::new("alice", PrincipalKind::User, "basic").with_namespace("basic")
}

fn login(app_origin: Option<&str>) -> Arc<ConsoleLogin> {
    let hash = crate::security::basic::hash_secret("pw-pw-pw-pw").unwrap();
    let users = format!("[[user]]\nusername = \"alice\"\nhash = \"{hash}\"\n");
    let store = Arc::new(UsersFile::parse(users.as_bytes()).unwrap());
    let basic = Arc::new(BasicProvider::new(store).unwrap());
    let mut cfg = SecurityConfig::default();
    cfg.console.app_origin = app_origin.map(str::to_string);
    ConsoleLogin::from_config(&cfg, Some(basic), None, &[])
        .unwrap()
        .unwrap()
}

/// The gateway's shape: login routes, the gate (auth paths exempt, then the
/// app-session and console-session providers), the login redirect and the
/// origin guard. `/v2/topology` and `/console/api/x` stand in for the gateway
/// APIs; the app-view routes stand in for the proxy and echo the principal.
fn gateway(login: &Arc<ConsoleLogin>) -> axum::Router {
    gateway_with(login, false)
}

/// [`gateway`], optionally with the console's SPA catch-all mounted.
fn gateway_with(login: &Arc<ConsoleLogin>, spa: bool) -> axum::Router {
    console_login::apply_login_redirect(gated(login, spa), Arc::clone(login), true)
}

/// The routes behind the auth gate, before the redirect and origin guard.
fn gated(login: &Arc<ConsoleLogin>, spa: bool) -> axum::Router {
    use axum::routing::{any, get};
    async fn who(p: Option<axum::Extension<Principal>>) -> Response {
        match p {
            Some(axum::Extension(p)) => p.qualified_id().into_response(),
            None => StatusCode::NO_CONTENT.into_response(),
        }
    }
    async fn ws_session(h: Option<axum::Extension<session::SessionHandle>>) -> Response {
        match h {
            Some(_) => "handle".into_response(),
            None => "none".into_response(),
        }
    }
    let mut providers: Vec<Arc<dyn AuthProvider>> = vec![Arc::new(ExemptPaths {
        exempt: Box::new(|req: &RequestParts<'_>| console_login::is_auth_path(req.path)),
    })];
    if let Some(p) = login.app_provider() {
        providers.push(Arc::new(p));
    }
    providers.push(Arc::new(login.provider()));
    let app = axum::Router::new()
        .route("/v2/topology", get(who))
        .route("/console/api/x", get(who))
        .route("/console/", get(who))
        .route("/console/app-view/{name}/handle", get(ws_session))
        .route("/console/app-view/{name}/", any(who))
        .route("/console/app-view/{name}/{*rest}", any(who))
        .merge(console_login::router(Arc::clone(login)));
    let app = if spa {
        app.fallback(get(|| async { "spa" }))
    } else {
        app
    };
    apply_gate(
        app,
        Arc::new(ChainGate {
            chain: ProviderChain::new(providers),
        }),
    )
}

fn get(host: &str, path: &str, cookie: Option<&str>) -> Request<Body> {
    let mut b = Request::get(path)
        .header(header::HOST, host)
        .header("sec-fetch-site", "same-origin");
    if let Some(c) = cookie {
        b = b.header(header::COOKIE, c);
    }
    b.body(Body::empty()).unwrap()
}

/// A handoff that went through all three steps: its token and the nonce
/// its browser's state cookie holds.
struct Issued {
    token: String,
    nonce: String,
}

/// Runs steps 1–3 for console session `sid` and `app` at `now`.
fn mint(apps: &AppSessions, sid: &str, app: &str, now: u64) -> Option<Issued> {
    let h = apps.mint_at(sid, app, "https://console.example.com", now)?;
    let nonce = random_token(32)?;
    let (back, _) = apps.bind_at(&h, app, &nonce, now)?;
    let token = apps.issue_at(&back, sid, app, now)?;
    Some(Issued { token, nonce })
}

/// Redeems `t` from the browser that holds its nonce.
fn redeem(apps: &AppSessions, t: &Issued, app: &str, now: u64) -> Option<String> {
    apps.redeem_at(&t.token, app, &t.nonce, now)
        .map(|()| t.nonce.clone())
}

async fn send(app: &axum::Router, req: Request<Body>) -> Response {
    app.clone().oneshot(req).await.unwrap()
}

fn location(r: &Response) -> String {
    r.headers()[header::LOCATION].to_str().unwrap().to_string()
}

async fn body(r: Response) -> String {
    let b = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
    String::from_utf8_lossy(&b).into_owned()
}

/// The value of hidden form input `name` in `page`.
fn form_value(page: &str, name: &str) -> String {
    let at = format!("name=\"{name}\" value=\"");
    let rest = &page[page.find(&at).unwrap_or_else(|| panic!("{page}")) + at.len()..];
    rest[..rest.find('"').unwrap()].replace("&amp;", "&")
}

/// The `Set-Cookie` header of `r` setting cookie `name`.
fn set_cookie(r: &Response, name: &str) -> Option<String> {
    r.headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .find(|v| v.starts_with(&format!("{name}=")))
}

/// A `POST` of form `body` to `path` on `host`.
fn post_form(host: &str, path: &str, body: &str, cookie: Option<&str>) -> Request<Body> {
    let mut b = Request::post(path)
        .header(header::HOST, host)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .header("sec-fetch-site", "same-site");
    if let Some(c) = cookie {
        b = b.header(header::COOKIE, c);
    }
    b.body(Body::from(body.to_string())).unwrap()
}

/// What steps 1–3 of a handoff leave in the browser: the redemption form's
/// token and `next`, and the state cookie (`name=value`).
struct Started {
    token: String,
    next: String,
    state: String,
}

/// Runs a fresh browser through steps 1–3 for `name`.
async fn start_handoff(app: &axum::Router, session_cookie: &str, name: &str) -> Started {
    start_handoff_in(app, session_cookie, name, None).await
}

/// Runs the browser holding app-origin cookie `jar` (`None`: a fresh one)
/// through steps 1–3 for `name`.
async fn start_handoff_in(
    app: &axum::Router,
    session_cookie: &str,
    name: &str,
    jar: Option<&str>,
) -> Started {
    let (to, path) = begin_url(app, session_cookie, name).await;
    let _ = to;
    let back = begin(app, &path, jar).await;
    finish_handoff(app, session_cookie, name, back.0, back.1).await
}

/// Step 1: the console's redirect to `begin`, and its path on the app host.
async fn begin_url(app: &axum::Router, session_cookie: &str, name: &str) -> (String, String) {
    let start = format!("{HANDOFF_PREFIX}{name}?next=%2Fconsole%2Fapp-view%2F{name}%2Fx%3Fq%3D1");
    let r = send(app, get(CONSOLE_HOST, &start, Some(session_cookie))).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    let to = location(&r);
    let prefix = format!("https://{APP_HOST}{HANDOFF_PREFIX}{name}/begin?h=");
    assert!(to.starts_with(&prefix), "{to}");
    assert!(!to.contains("token="), "no token in a URL: {to}");
    // Step 2: the app origin sets the browser credential (a fresh browser
    // has none) and sends us back.
    let path = to
        .strip_prefix(&format!("https://{APP_HOST}"))
        .unwrap()
        .to_string();
    (to, path)
}

/// Step 2 from the browser holding `jar`: the console return URL and the
/// browser's app-origin cookies (`name=value[; name=value]`) afterwards.
/// `begin` never sets the app credential: a browser without one gets only
/// the bootstrap credential, which authorizes nothing.
async fn begin(app: &axum::Router, path: &str, jar: Option<&str>) -> (String, String) {
    let r = send(app, get(APP_HOST, path, jar)).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert!(
        set_cookie(&r, APP_COOKIE).is_none(),
        "begin never sets the app credential"
    );
    let state = match (jar, set_cookie(&r, BOOT_COOKIE)) {
        (Some(j), None) => j.to_string(),
        (jar, Some(set)) => {
            for attr in ["HttpOnly", "Secure", "SameSite=Lax", "Path=/;"] {
                assert!(set.contains(attr), "{set}");
            }
            assert!(!set.contains("Domain"), "host-only: {set}");
            let boot = set.split(';').next().unwrap().to_string();
            match jar {
                Some(j) => format!("{j}; {boot}"),
                None => boot,
            }
        }
        (None, None) => panic!("a fresh browser gets a bootstrap credential"),
    };
    // A browser without a binding gets one at `begin` (#3747).
    let state = match set_cookie(&r, BIND_COOKIE) {
        Some(set) => {
            assert!(set.contains("HttpOnly") && set.contains("Secure"), "{set}");
            assert!(!set.contains("Domain"), "host-only: {set}");
            format!("{state}; {}", set.split(';').next().unwrap())
        }
        None => state,
    };
    (location(&r), state)
}

/// Step 3: follows the return URL `back` with the console session.
async fn finish_handoff(
    app: &axum::Router,
    session_cookie: &str,
    name: &str,
    back: String,
    state: String,
) -> Started {
    let path = back
        .strip_prefix(&format!("https://{CONSOLE_HOST}"))
        .unwrap_or_else(|| panic!("{back}"));
    assert!(
        path.starts_with(&format!("{HANDOFF_PREFIX}{name}?h=")),
        "{path}"
    );
    // Step 3: the console answers with a self-submitting POST form.
    let r = send(app, get(CONSOLE_HOST, path, Some(session_cookie))).await;
    assert_eq!(r.status(), StatusCode::OK);
    let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap()
        .to_string();
    assert!(
        csp.contains("form-action https://apps.example.com"),
        "{csp}"
    );
    assert!(csp.contains("script-src 'sha256-"), "{csp}");
    let page = body(r).await;
    assert!(
        page.contains(&format!(
            "<form method=\"post\" action=\"https://{APP_HOST}{HANDOFF_PREFIX}{name}/redeem\">"
        )),
        "{page}"
    );
    Started {
        token: form_value(&page, "token"),
        next: form_value(&page, "next"),
        state,
    }
}

/// The form body redeeming `s`.
fn redeem_body(s: &Started) -> String {
    format!(
        "token={}&next={}",
        console_login::query_encode(&s.token),
        console_login::query_encode(&s.next)
    )
}

/// The redemption path of app `name`.
fn redeem_path(name: &str) -> String {
    format!("{HANDOFF_PREFIX}{name}/redeem")
}

/// `cookie` plus the browser binding ([`BIND_COOKIE`]) held in `jar`: the
/// app credential authenticates only alongside it (#3747).
fn with_binding(cookie: &str, jar: &str) -> String {
    match jar
        .split("; ")
        .find(|c| c.starts_with(&format!("{BIND_COOKIE}=")))
    {
        Some(b) => format!("{cookie}; {b}"),
        None => cookie.to_string(),
    }
}

/// Walks the whole handoff for `name` and returns the app cookie and the
/// browser binding.
async fn hand_off(app: &axum::Router, session_cookie: &str, name: &str) -> String {
    let s = start_handoff(app, session_cookie, name).await;
    let r = send(
        app,
        post_form(
            APP_HOST,
            &redeem_path(name),
            &redeem_body(&s),
            Some(&s.state),
        ),
    )
    .await;
    assert_eq!(
        r.status(),
        StatusCode::OK,
        "a page, not a cross-site redirect"
    );
    // A first-time redemption sets the app credential; the bootstrap
    // credential authorizes nothing.
    let jar = match set_cookie(&r, APP_COOKIE) {
        Some(set) => {
            for attr in ["HttpOnly", "Secure", "SameSite=Lax", "Path=/;"] {
                assert!(set.contains(attr), "{set}");
            }
            with_binding(set.split(';').next().unwrap(), &s.state)
        }
        None => s.state.clone(),
    };
    let page = body(r).await;
    assert!(
        page.contains(&format!("url=/console/app-view/{name}/x?q=1\"")),
        "{page}"
    );
    jar
}

/// The #2854 acceptance test: with isolation configured, an embedded app (its
/// JavaScript runs on the app origin and holds only what the browser sends
/// there) cannot reach the gateway APIs with the user's console session.
#[tokio::test]
async fn an_embedded_app_cannot_reach_gateway_apis_with_the_console_session() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let session_cookie = format!("{}={}", session::SESSION_COOKIE, n.id);

    // Baseline: the console session reaches /v2 on the console origin.
    let r = send(
        &app,
        get(CONSOLE_HOST, "/v2/topology", Some(&session_cookie)),
    )
    .await;
    assert_eq!(body(r).await, "basic:alice");

    // The console origin no longer serves app UIs to a browser: it redirects
    // into the handoff.
    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/app-view/acme/x?q=1",
            Some(&session_cookie),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        location(&r),
        "/console/auth/app-handoff/acme?next=/console/app-view/acme/x%3Fq%3D1"
    );
    let post = Request::post("/console/app-view/acme/x")
        .header(header::HOST, CONSOLE_HOST)
        .header(header::COOKIE, &session_cookie)
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        send(&app, post).await.status(),
        StatusCode::MISDIRECTED_REQUEST
    );
    // A non-browser client (no Sec-Fetch-*, no session cookie) passes through
    // to the gate unchanged (here: no credential, so 401 — not a redirect).
    let cli = Request::get("/console/app-view/acme/api/x")
        .header(header::HOST, CONSOLE_HOST)
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, cli).await.status(), StatusCode::UNAUTHORIZED);
    // Review #3371 (round 11): server-side Node.js `fetch` sends only
    // `Sec-Fetch-Mode`; that is not a browser, so neither GET nor POST is
    // moved to the app origin.
    for method in ["GET", "POST"] {
        let node = Request::builder()
            .method(method)
            .uri("/console/app-view/acme/api/x")
            .header(header::HOST, CONSOLE_HOST)
            .header("sec-fetch-mode", "cors")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            send(&app, node).await.status(),
            StatusCode::UNAUTHORIZED,
            "{method}"
        );
    }
    // `Sec-Fetch-Dest` (sent only by browsers) still marks a browser.
    let dest = Request::get("/console/app-view/acme/x")
        .header(header::HOST, CONSOLE_HOST)
        .header("sec-fetch-dest", "iframe")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, dest).await.status(), StatusCode::SEE_OTHER);

    let app_cookie = hand_off(&app, &session_cookie, "acme").await;

    // The app reaches its own proxy path on the app origin, as the user.
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&app_cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body(r).await, "basic:alice");
    // A session-bound long-lived connection gets the console session handle,
    // so logout ends it.
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/handle", Some(&app_cookie)),
    )
    .await;
    assert_eq!(body(r).await, "handle");

    // Gateway APIs are not served on the app origin at all — whatever the
    // app sends, including a stolen console session cookie.
    for path in [
        "/v2/topology",
        "/console/api/x",
        "/console/",
        "/console/auth/session",
        "/console/auth/login",
    ] {
        for cookie in [app_cookie.as_str(), session_cookie.as_str()] {
            let r = send(&app, get(APP_HOST, path, Some(cookie))).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{path} {cookie}");
        }
    }
    // The console session cookie is not honoured on the app origin even on
    // the proxy path.
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&session_cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // The app cookie is rejected by /v2 on the console origin…
    let r = send(&app, get(CONSOLE_HOST, "/v2/topology", Some(&app_cookie))).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    // …and by every other app's proxy path.
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/other/x", Some(&app_cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);

    // Logout revokes the app session with the console session.
    login.sessions().remove(&n.id);
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&app_cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn without_app_origin_app_views_stay_on_the_console_origin() {
    let login = login(None);
    assert!(login.app_provider().is_none());
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/app-view/acme/x", Some(&cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK, "unchanged behaviour");
    assert_eq!(body(r).await, "basic:alice");
    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/auth/app-handoff/acme",
            Some(&cookie),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND, "no handoff route");
    let r = send(&app, get(CONSOLE_HOST, "/console/auth/config", None)).await;
    assert!(body(r).await.contains("\"appOrigin\":null"));
}

#[tokio::test]
async fn config_reports_the_app_origin() {
    let app = gateway(&login(Some("https://Apps.Example.com:443/")));
    let r = send(&app, get(CONSOLE_HOST, "/console/auth/config", None)).await;
    assert!(
        body(r)
            .await
            .contains("\"appOrigin\":\"https://apps.example.com\""),
        "default port dropped, lowercased"
    );
}

#[tokio::test]
async fn handoff_needs_a_live_session_and_the_right_origin() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    // Signed out: a top-level sign-in page, nothing minted.
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/auth/app-handoff/acme", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let forged = format!("{}=forged", session::SESSION_COOKIE);
    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/auth/app-handoff/acme",
            Some(&forged),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    // Bad app names are refused.
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/auth/app-handoff/a%3Bb",
            Some(&cookie),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    // Redeem only on the app origin; mint only on the console origin.
    let r = send(
        &app,
        post_form(CONSOLE_HOST, &redeem_path("acme"), "token=x", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    let r = send(
        &app,
        get(APP_HOST, "/console/auth/app-handoff/acme", Some(&cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    // Unknown token.
    let r = send(
        &app,
        post_form(APP_HOST, &redeem_path("acme"), "token=x", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

#[test]
fn handoff_tokens_are_single_use_app_bound_and_expire() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let n = console.create_at(alice(), None, 1_000).unwrap();
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    assert!(
        mint(&apps, "forged", "acme", 1_000).is_none(),
        "needs a live session"
    );

    let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
    let id = redeem(&apps, &t, "acme", 1_001).unwrap();
    assert!(redeem(&apps, &t, "acme", 1_001).is_none(), "single use");
    assert_eq!(apps.lookup_at(&id, "acme", 1_002).unwrap().0, alice());
    assert!(apps.lookup_at(&id, "other", 1_002).is_none(), "app-bound");

    let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
    assert!(
        redeem(&apps, &t, "other", 1_001).is_none(),
        "for another app"
    );
    assert!(
        redeem(&apps, &t, "acme", 1_001).is_none(),
        "consumed on mismatch"
    );

    // Elapsed time never runs backward: the steps above already read 1_001.
    let t = mint(&apps, &n.id, "acme", 1_001).unwrap();
    assert!(
        redeem(&apps, &t, "acme", 1_001 + HANDOFF_TTL_SECS).is_none(),
        "expired"
    );

    let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
    console.remove(&n.id);
    assert!(redeem(&apps, &t, "acme", 1_001).is_none(), "session ended");
    assert!(
        apps.lookup_at(&id, "acme", 1_002).is_none(),
        "logout revokes"
    );
}

#[test]
fn app_origin_parsing() {
    let o = AppOrigin::parse("https://apps.example.com").unwrap();
    assert_eq!(o.origin(), "https://apps.example.com");
    let o = AppOrigin::parse("http://127.0.0.1:9000").unwrap();
    assert_eq!(o.origin(), "http://127.0.0.1:9000");
    let o = AppOrigin::parse("https://apps.example.com/").unwrap();
    assert_eq!(o.origin(), "https://apps.example.com");
    for bad in [
        "http://apps.example.com",
        "https://apps.example.com/x",
        "https://apps.example.com/?q",
        // Paths that URL normalisation would collapse to `/`.
        "https://apps.example.com/ui/..",
        "https://apps.example.com/.",
        "https://apps.example.com/%2e",
        "https://apps.example.com//",
        // Backslashes the URL parser treats as path separators.
        "https://apps.example.com\\ui\\..",
        "https://apps.example.com\\",
        // No explicit `://` delimiter: the raw path check must not be skipped.
        "https:apps.example.com/ui/..",
        "https:/apps.example.com/ui/..",
        "https://apps.example.com#",
        "https://apps.example.com?",
        "https://u:p@apps.example.com",
        "apps.example.com",
        "ftp://apps.example.com",
    ] {
        assert!(AppOrigin::parse(bad).is_err(), "{bad}");
    }
    let o = AppOrigin::parse("https://apps.example.com").unwrap();
    let mut h = HeaderMap::new();
    h.insert(header::HOST, "APPS.example.com:443".parse().unwrap());
    assert!(o.matches(&h, None));
    assert!(o.matches(&HeaderMap::new(), Some("apps.example.com")));
    h.insert(header::HOST, "apps.example.com.evil".parse().unwrap());
    assert!(!o.matches(&h, None));
}

#[test]
fn landing_paths_stay_inside_the_app() {
    assert_eq!(sanitize_next("acme", None), "/console/app-view/acme/");
    for ok in [
        "/console/app-view/acme/",
        "/console/app-view/acme/x/y?q=1#h",
        "/console/app-view/acme/x?source=https://example.com",
        "/console/app-view/acme/x#a//b",
    ] {
        assert_eq!(sanitize_next("acme", Some(ok)), ok);
    }
    for bad in [
        "/console/app-view/other/",
        "/console/app-view/acme/../other/",
        "/console/app-view/acme/%2e%2e/other/",
        "/console/app-view/acme//evil",
        "https://evil.example/console/app-view/acme/",
        "/v2/topology",
        "/console/app-view/acme/\nx",
    ] {
        assert_eq!(
            sanitize_next("acme", Some(bad)),
            "/console/app-view/acme/",
            "{bad:?}"
        );
    }
}

#[test]
fn app_names_and_paths() {
    for ok in ["acme", "Work-force_1.2"] {
        assert!(valid_app_name(ok), "{ok}");
    }
    for bad in ["", ".", "..", "a/b", "a;b", "a b", "a%2f"] {
        assert!(!valid_app_name(bad), "{bad}");
    }
    assert_eq!(app_of_path("/console/app-view/acme/x"), Some("acme"));
    assert_eq!(app_of_path("/console/app-view/acme/"), Some("acme"));
    assert_eq!(app_of_path("/console/app-view/acme"), None);
    assert_eq!(app_of_path("/console/app-viewer/acme/"), None);
}

#[test]
fn proxied_apps_never_see_the_app_cookie() {
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        format!("{APP_COOKIE}=secret; theirs=1").parse().unwrap(),
    );
    assert_eq!(
        console_login::app_cookie_header(&h).as_deref(),
        Some("theirs=1")
    );
}

/// An app origin the console session provider would trust cross-origin (an
/// explicit CORS allow-list entry, with or without a trailing `/`) would let
/// app JavaScript call /v2 with the console cookie, undoing the isolation.
/// Startup must refuse it; a `*` wildcard grants no trust, so it is allowed.
#[test]
fn app_origin_in_allowed_origins_is_rejected() {
    let build = |allowed: &[&str]| {
        let hash = crate::security::basic::hash_secret("pw-pw-pw-pw").unwrap();
        let users = format!("[[user]]\nusername = \"alice\"\nhash = \"{hash}\"\n");
        let store = Arc::new(UsersFile::parse(users.as_bytes()).unwrap());
        let basic = Arc::new(BasicProvider::new(store).unwrap());
        let mut cfg = SecurityConfig::default();
        cfg.console.app_origin = Some("https://Apps.Example.com".into());
        let allowed: Vec<String> = allowed.iter().map(|s| (*s).to_string()).collect();
        ConsoleLogin::from_config(&cfg, Some(basic), None, &allowed).map(|l| l.is_some())
    };
    for bad in [
        &["https://apps.example.com"][..],
        &[" https://apps.example.com/ "][..],
        // `null` names no caller (sandboxed iframes, file://): never trusted.
        &["null"][..],
        &["https://other.example.com", " null "][..],
    ] {
        assert!(build(bad).is_err(), "{bad:?}");
    }
    assert!(build(&["*", "https://other.example.com"]).unwrap());
}

#[tokio::test]
async fn handoff_refuses_a_console_on_the_app_host_at_another_port() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let cookie = format!(
        "{}={}",
        session::SESSION_COOKIE,
        login.sessions().create(alice(), None).unwrap().id
    );
    let r = send(
        &app,
        get(
            "apps.example.com:8443",
            "/console/auth/app-handoff/acme",
            Some(&cookie),
        ),
    )
    .await;
    assert_ne!(
        r.status(),
        StatusCode::SEE_OTHER,
        "port alone is no isolation"
    );
    let o = AppOrigin::parse("https://apps.example.com").unwrap();
    assert!(o.same_host("APPS.example.com:8443"));
    assert!(!o.same_host("console.example.com"));
    let v6 = AppOrigin::parse("http://[::1]:9000").unwrap();
    assert!(v6.same_host("[::1]:8080"));
    assert!(!v6.same_host("[::2]:9000"));
}

#[tokio::test]
async fn unknown_handoff_urls_are_404_on_both_origins() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway_with(&login, true);
    for host in [APP_HOST, CONSOLE_HOST] {
        for path in [
            "/console/auth/app-handoff/acme/other",
            "/console/auth/app-handoff/acme/redeem/x",
            "/console/auth/app-handoff/",
        ] {
            let r = send(&app, get(host, path, None)).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{host}{path}");
        }
    }
}

#[test]
fn repeated_handoffs_do_not_exhaust_the_store() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let n = console.create_at(alice(), None, 1_000).unwrap();
    let mut ids = Vec::new();
    for i in 0..(MAX_APP_SESSIONS_PER_APP * 4) {
        let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
        ids.push(redeem(&apps, &t, "acme", 1_000).unwrap());
        assert!(apps.sizes().1 <= MAX_APP_SESSIONS_PER_APP, "{i}");
    }
    // The newest (concurrent tabs) stay valid; the oldest were dropped.
    for id in &ids[ids.len() - MAX_APP_SESSIONS_PER_APP..] {
        assert!(apps.lookup_at(id, "acme", 1_000).is_some());
    }
    assert!(apps.lookup_at(&ids[0], "acme", 1_000).is_none());
    // Another app keeps its own budget.
    let t = mint(&apps, &n.id, "other", 1_000).unwrap();
    assert!(redeem(&apps, &t, "other", 1_000).is_some());
}

#[test]
fn rejected_app_origin_values_are_not_echoed() {
    for bad in [
        "https://user:hunter2@apps.example.com",
        "https://apps.example.com/?k=hunter2",
    ] {
        let err = AppOrigin::parse(bad).unwrap_err().to_string();
        assert!(!err.contains("hunter2"), "{err}");
    }
}

#[test]
fn landing_page_escapes_the_target() {
    let r = landing_page("/console/app-view/acme/x?a=\"><script>");
    let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap()
        .to_string();
    assert!(csp.contains("default-src 'none'"));
    let page = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(body(r));
    assert!(!page.contains("<script>"), "{page}");
}

#[tokio::test]
async fn app_origin_serves_only_app_routes_not_the_spa_shell() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway_with(&login, true);
    for path in [
        "/console/app-view/",
        "/console/app-view//x",
        "/console/app-view/../console/",
        "/console/app-view-icon/acme",
    ] {
        let r = send(&app, get(APP_HOST, path, None)).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn without_the_app_view_proxy_the_app_origin_serves_nothing() {
    // The standalone console: SPA catch-all, no app-view proxy routes.
    let login = login(Some("https://apps.example.com"));
    let app = console_login::apply_login_redirect(
        axum::Router::new()
            .merge(console_login::router(Arc::clone(&login)))
            .fallback(axum::routing::get(|| async { "spa" })),
        Arc::clone(&login),
        false,
    );
    for path in [
        "/console/app-view/acme/",
        "/console/auth/app-handoff/acme/redeem",
    ] {
        let r = send(&app, get(APP_HOST, path, None)).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{path}");
    }
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/auth/app-handoff/acme", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
}

#[test]
fn only_the_schemes_default_port_aliases_the_app_origin() {
    let o = AppOrigin::parse("https://apps.example.com").unwrap();
    let m = |h: &str| {
        let mut hm = HeaderMap::new();
        hm.insert(header::HOST, HeaderValue::from_str(h).unwrap());
        o.matches(&hm, None)
    };
    assert!(m("apps.example.com"));
    assert!(m("apps.example.com:443"));
    assert!(!m("apps.example.com:80"), "http port is another origin");
    let l = AppOrigin::parse("http://127.0.0.1:8081").unwrap();
    let mut hm = HeaderMap::new();
    hm.insert(header::HOST, HeaderValue::from_static("127.0.0.1"));
    assert!(!l.matches(&hm, None));
}

#[tokio::test]
async fn same_origin_requests_authenticate_when_host_carries_the_default_port() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let app_cookie = hand_off(&app, &cookie, "acme").await;
    let req = Request::post("/console/app-view/acme/api")
        .header(header::HOST, "apps.example.com:443")
        .header(header::ORIGIN, "https://apps.example.com")
        .header("sec-fetch-site", "same-origin")
        .header(header::COOKIE, &app_cookie)
        .body(Body::empty())
        .unwrap();
    let r = send(&app, req).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body(r).await, "basic:alice");
}

#[test]
fn one_console_session_cannot_exhaust_the_shared_stores() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let greedy = console.create_at(alice(), None, 1_000).unwrap();
    // Many app names (existing or not): bounded per session.
    for i in 0..(MAX_APP_SESSIONS_PER_SESSION * 3) {
        let t = mint(&apps, &greedy.id, &format!("app{i}"), 1_000).unwrap();
        redeem(&apps, &t, &format!("app{i}"), 1_000).unwrap();
    }
    assert!(apps.sizes().1 <= MAX_APP_SESSIONS_PER_SESSION);
    // Unredeemed handoffs: bounded per session.
    for i in 0..(MAX_HANDOFFS_PER_SESSION * 3) {
        mint(&apps, &greedy.id, &format!("x{i}"), 1_000).unwrap();
    }
    assert!(apps.sizes().0 <= MAX_HANDOFFS_PER_SESSION);
    // Another user is unaffected.
    let other = console.create_at(alice(), None, 1_000).unwrap();
    let t = mint(&apps, &other.id, "acme", 1_000).unwrap();
    assert!(redeem(&apps, &t, "acme", 1_000).is_some());
    const {
        assert!(
            MAX_APP_SESSIONS >= super::super::session::MAX_SESSIONS * MAX_APP_SESSIONS_PER_SESSION
        )
    };
    const { assert!(MAX_HANDOFFS >= super::super::session::MAX_SESSIONS * MAX_HANDOFFS_PER_SESSION) };
}

#[test]
fn tables_never_hold_the_console_cookie() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let n = console.create_at(alice(), None, 1_000).unwrap();
    let pending = mint(&apps, &n.id, "acme", 1_000).unwrap();
    let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
    let id = redeem(&apps, &t, "acme", 1_000).unwrap();
    let dump = format!("{apps:?}");
    assert!(!dump.contains(&n.id), "console cookie in app tables");
    let (_, key) = apps.lookup_at(&id, "acme", 1_000).unwrap();
    assert_eq!(key, session::SessionKey::of(&n.id));
    assert!(!format!("{key:?}").contains(&n.id));
    let h = session::SessionHandle::capture_key_at(Arc::clone(&console), key, 1_000).unwrap();
    assert!(
        !format!("{h:?}").contains(&n.id),
        "console cookie in handle"
    );
    assert!(h.is_live_at(1_000));
    console.remove(&n.id);
    assert!(!h.is_live_at(1_000), "logout revokes the key-based handle");
    assert!(redeem(&apps, &pending, "acme", 1_000).is_none());
}

#[test]
fn indexes_are_released_with_their_entries() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let n = console.create_at(alice(), None, 1_000).unwrap();
    // Redeemed and expired handoffs leave no per-session index behind.
    for _ in 0..MAX_APP_SESSIONS_PER_SESSION {
        let t = mint(&apps, &n.id, "acme", 1_000).unwrap();
        redeem(&apps, &t, "acme", 1_000).unwrap();
    }
    let _ = mint(&apps, &n.id, "acme", 1_000).unwrap();
    assert!(mint(&apps, &n.id, "acme", 1_000 + HANDOFF_TTL_SECS + 1).is_some());
    {
        let h = apps.handoffs.lock().unwrap();
        assert_eq!(h.by_token.len(), 1, "expired handoff swept");
        assert_eq!(h.by_session.len(), 1);
        assert_eq!(h.by_session.values().map(VecDeque::len).sum::<usize>(), 1);
    }
    // Dropping app sessions releases their per-session index.
    let (_, s) = apps.sizes();
    assert!(s > 0);
    let mut s = apps.sessions.lock().unwrap();
    let keys: Vec<[u8; 32]> = s.by_id.keys().copied().collect();
    for k in keys {
        s.remove(&k);
    }
    assert!(s.by_session.is_empty(), "per-session index released");
}

/// A handoff is minted only for a console-origin or user-typed navigation.
/// A sibling same-site host (or any other site) starting the handoff gets a
/// non-frameable confirmation page and nothing is minted, so it cannot
/// issue an app session without a console-origin action.
#[tokio::test]
async fn handoff_mints_only_for_console_origin_provenance() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let start = "/console/auth/app-handoff/acme?next=%2Fconsole%2Fapp-view%2Facme%2Fx";
    for site in ["same-site", "cross-site", "bogus"] {
        let req = Request::get(start)
            .header(header::HOST, CONSOLE_HOST)
            .header("sec-fetch-site", site)
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .unwrap();
        let r = send(&app, req).await;
        assert_eq!(r.status(), StatusCode::OK, "{site}");
        assert!(r.headers().get(header::LOCATION).is_none(), "{site}");
        assert_eq!(r.headers()["x-frame-options"], "DENY");
        let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
            .to_str()
            .unwrap();
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        let page = body(r).await;
        assert!(!page.contains("token="), "{page}");
        assert!(
            page.contains("href=\"/console/auth/app-handoff/acme?next=/console/app-view/acme/x\""),
            "{page}"
        );
        assert!(!page.contains("http-equiv"), "no auto-navigation: {page}");
    }
    assert_eq!(login.app_sessions().unwrap().sizes().0, 0, "nothing minted");
    for site in ["same-origin", "none"] {
        let req = Request::get(start)
            .header(header::HOST, CONSOLE_HOST)
            .header("sec-fetch-site", site)
            .header(header::COOKIE, &cookie)
            .body(Body::empty())
            .unwrap();
        let r = send(&app, req).await;
        assert_eq!(r.status(), StatusCode::SEE_OTHER, "{site}");
        assert!(location(&r).contains("/begin?h="), "{site}");
    }
}

#[tokio::test]
async fn console_origin_app_view_pass_through_is_never_cacheable() {
    use axum::routing::any;
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = Arc::new(AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        console,
    ));
    let app = axum::Router::new()
        .route(
            "/console/app-view/{name}/{*rest}",
            any(|| async {
                (
                    [
                        (header::CACHE_CONTROL, "public, max-age=3600"),
                        (header::CONTENT_SECURITY_POLICY, "script-src *"),
                    ],
                    "app code",
                )
            }),
        )
        .layer(axum::middleware::from_fn_with_state(
            OriginGuard {
                apps,
                serves_app_view: true,
            },
            origin_guard,
        ));
    // A non-browser client passes through on the console origin, but the
    // app's public Cache-Control is overridden.
    let cli = Request::get("/console/app-view/acme/app.js")
        .header(header::HOST, CONSOLE_HOST)
        .body(Body::empty())
        .unwrap();
    let r = send(&app, cli).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    // A browser without Fetch Metadata and without a cookie (admitted by a
    // loopback-style gate) is indistinguishable from a CLI: the response is
    // inert on the console origin (sandboxed, no sniffing), even when the
    // app sends its own permissive CSP.
    let doc = Request::get("/console/app-view/acme/index.html")
        .header(header::HOST, CONSOLE_HOST)
        .header(header::ACCEPT, "text/html")
        .body(Body::empty())
        .unwrap();
    let r = send(&app, doc).await;
    assert_eq!(r.status(), StatusCode::OK);
    let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap();
    assert!(csp.starts_with("sandbox;"), "{csp}");
    assert_eq!(r.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");

    // On the app origin, the app's public cache policy is overridden too:
    // the response is gated on the per-user app session.
    let on_app = Request::get("/console/app-view/acme/app.js")
        .header(header::HOST, "apps.example.com")
        .body(Body::empty())
        .unwrap();
    let r = send(&app, on_app).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(r.headers()[header::CACHE_CONTROL], "private, no-cache");
}

/// #2854, at the gateway itself (no browser, no CORS): a credentialed console
/// API request carrying the console session cookie but an embedded-app
/// provenance (the app origin's `Origin`/`Referer`, or a same-site/cross-site
/// `Sec-Fetch-Site`) is REJECTED by the gateway before any handler runs; the
/// same request with console-origin provenance is accepted. CORS only hides
/// the response from the app; this proves the gateway refuses to act on the
/// request. The refusal is the gate's standard 401 (the session provider's
/// provenance rule, shared with Basic: `basic::browser_origin_permitted`), so
/// a refused request is indistinguishable from an unauthenticated one.
#[tokio::test]
async fn gateway_rejects_console_session_requests_with_embedded_app_provenance() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let session_cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let app_url = "https://apps.example.com/console/app-view/acme/index.html";
    let req = |method: &str, path: &str, extra: &[(&str, &str)]| {
        let mut b = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, CONSOLE_HOST)
            .header(header::COOKIE, &session_cookie);
        for (k, v) in extra {
            b = b.header(*k, *v);
        }
        b.body(Body::empty()).unwrap()
    };
    let embedded: [&[(&str, &str)]; 5] = [
        &[
            ("origin", "https://apps.example.com"),
            ("sec-fetch-site", "same-site"),
        ],
        &[("origin", "https://apps.example.com")],
        &[("referer", app_url)],
        &[("referer", app_url), ("sec-fetch-site", "same-site")],
        &[
            ("origin", "https://apps.example.com"),
            ("sec-fetch-site", "cross-site"),
        ],
    ];
    for path in ["/v2/topology", "/console/api/x"] {
        for method in ["GET", "POST"] {
            for extra in embedded {
                let r = send(&app, req(method, path, extra)).await;
                assert_eq!(
                    r.status(),
                    StatusCode::UNAUTHORIZED,
                    "{method} {path} with {extra:?} must be refused by the gateway"
                );
                assert!(
                    !body(r).await.contains("alice"),
                    "the handler never ran for {method} {path} with {extra:?}"
                );
            }
        }
        // The same credentialed request from the console origin is accepted.
        for extra in [
            &[("sec-fetch-site", "same-origin")][..],
            &[
                ("origin", "https://console.example.com"),
                ("sec-fetch-site", "same-origin"),
            ][..],
            &[("referer", "https://console.example.com/console/")][..],
        ] {
            let r = send(&app, req("GET", path, extra)).await;
            assert_eq!(r.status(), StatusCode::OK, "{path} with {extra:?}");
            assert_eq!(body(r).await, "basic:alice");
        }
    }
}

/// #2854: the gate-exempt `/console/auth/session` and `/console/auth/logout`
/// handlers apply the session provider's isolation-mode provenance rule, so a
/// sibling app host (cross-origin `Referer`, or no provenance at all) can
/// neither read nor end the console session; isolation off is unchanged.
#[tokio::test]
async fn session_and_logout_handlers_apply_isolation_provenance() {
    for (isolated, origin) in [(true, Some("https://apps.example.com")), (false, None)] {
        let login = login(origin);
        let app = console_login::router(login.clone());
        let id = login.sessions().create(alice(), None).unwrap().id;
        let cookie = format!("{}={id}", session::SESSION_COOKIE);
        let req = |method: &str, path: &str, referer: Option<&str>| {
            let mut b = Request::builder()
                .method(method)
                .uri(path)
                .header(header::HOST, CONSOLE_HOST)
                .header(header::COOKIE, &cookie)
                .header(header::ACCEPT, "application/json");
            if let Some(r) = referer {
                b = b.header(header::REFERER, r);
            }
            b.body(Body::empty()).unwrap()
        };
        let foreign = Some("https://apps.example.com/console/app-view/acme/");
        for referer in [foreign, None] {
            let r = send(&app, req("GET", console_login::SESSION_PATH, referer)).await;
            let want = if isolated {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::OK
            };
            assert_eq!(r.status(), want, "session isolated={isolated} {referer:?}");
            let r = send(&app, req("POST", "/console/auth/logout", referer)).await;
            if isolated {
                assert_eq!(r.status(), StatusCode::FORBIDDEN, "logout {referer:?}");
                assert!(login.sessions().lookup(&id).is_some(), "session kept");
            } else {
                assert_eq!(r.status(), StatusCode::NO_CONTENT);
                break;
            }
        }
        if isolated {
            let own = Some("https://console.example.com/console/");
            let r = send(&app, req("GET", console_login::SESSION_PATH, own)).await;
            assert_eq!(r.status(), StatusCode::OK, "console-origin referer");
        }
    }
}

/// Review #3371: the gate-exempt session/logout handlers judge the
/// `Referer` against the request's authority exactly as the gate does: an
/// HTTP/2 `:authority` without `Host` is used, and a `Host` carrying the
/// scheme's default port equals the browser's port-less `Referer` (a
/// non-default port never does).
#[tokio::test]
async fn session_handlers_use_the_request_authority_and_default_port() {
    let login = login(Some("https://apps.example.com"));
    let app = console_login::router(login.clone());
    let id = login.sessions().create(alice(), None).unwrap().id;
    let cookie = format!("{}={id}", session::SESSION_COOKIE);
    let referer = "https://console.example.com/console/";
    let req = |uri: &str, host: Option<&str>| {
        let mut b = Request::get(uri)
            .header(header::COOKIE, &cookie)
            .header(header::REFERER, referer);
        if let Some(h) = host {
            b = b.header(header::HOST, h);
        }
        b.body(Body::empty()).unwrap()
    };
    let path = console_login::SESSION_PATH;
    let h2 = format!("https://{CONSOLE_HOST}{path}");
    let r = send(&app, req(&h2, None)).await;
    assert_eq!(r.status(), StatusCode::OK, "HTTP/2 :authority");
    let r = send(&app, req(path, Some("console.example.com:443"))).await;
    assert_eq!(r.status(), StatusCode::OK, "default port");
    let r = send(&app, req(path, Some("console.example.com:8443"))).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN, "other port");
}

fn hdrs(pairs: &[(&'static str, &str)]) -> HeaderMap {
    let mut h = HeaderMap::new();
    for (k, v) in pairs {
        h.append(*k, HeaderValue::from_str(v).unwrap());
    }
    h
}

#[test]
fn app_provenance_requires_full_app_origin_or_fetch_metadata_or_referer() {
    let o = "https://apps.example.com";
    // Origin: exact full origin only (a wrong scheme is another origin).
    assert!(app_provenance(&hdrs(&[("origin", o)]), o));
    assert!(!app_provenance(
        &hdrs(&[("origin", "http://apps.example.com")]),
        o
    ));
    assert!(!app_provenance(&hdrs(&[("origin", "null")]), o));
    // Fetch Metadata.
    assert!(app_provenance(
        &hdrs(&[("sec-fetch-site", "same-origin")]),
        o
    ));
    assert!(!app_provenance(
        &hdrs(&[("sec-fetch-site", "same-site")]),
        o
    ));
    // Neither: a Referer from the app origin is required.
    assert!(!app_provenance(&hdrs(&[]), o));
    assert!(app_provenance(
        &hdrs(&[("referer", "https://apps.example.com/")]),
        o
    ));
    assert!(app_provenance(
        &hdrs(&[("referer", "https://apps.example.com")]),
        o
    ));
    assert!(!app_provenance(
        &hdrs(&[("referer", "http://apps.example.com/")]),
        o
    ));
    assert!(!app_provenance(
        &hdrs(&[("referer", "https://apps.example.com.evil.test/")]),
        o
    ));
    assert!(!app_provenance(
        &hdrs(&[("referer", "https://apps.example.com:8443/")]),
        o
    ));
}

#[test]
fn app_cache_control_is_gateway_owned() {
    let cc = |v: &[&str]| {
        let mut h = HeaderMap::new();
        for x in v {
            h.append(header::CACHE_CONTROL, HeaderValue::from_str(x).unwrap());
        }
        app_cache_control(&h)
    };
    assert_eq!(cc(&[]), "private, no-cache");
    assert_eq!(cc(&["public, max-age=600"]), "private, no-cache");
    // An extension or quoted value mentioning no-store cannot keep `public`.
    assert_eq!(cc(&["public, x-no-store-hint"]), "private, no-cache");
    assert_eq!(cc(&["public, ext=\"no-store\""]), "private, no-cache");
    // A real no-store directive in any field wins.
    assert_eq!(cc(&["public", "No-Store"]), "no-store");
    assert_eq!(cc(&["max-age=0, no-store"]), "no-store");
}

#[test]
fn gateway_cache_policy_strips_targeted_cache_headers() {
    for policy in ["no-store", "private, no-cache"] {
        let mut h = HeaderMap::new();
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("public"));
        for name in TARGETED_CACHE_HEADERS {
            h.insert(name, HeaderValue::from_static("max-age=600"));
        }
        set_cache_policy(&mut h, HeaderValue::from_static(policy));
        assert_eq!(h.get_all(header::CACHE_CONTROL).iter().count(), 1);
        assert_eq!(h[header::CACHE_CONTROL], policy);
        for name in TARGETED_CACHE_HEADERS {
            assert!(!h.contains_key(name), "{name} survived");
        }
    }
    // The console-origin pass-through path goes through the same helper.
    let mut resp = Response::new(Body::empty());
    resp.headers_mut()
        .insert("surrogate-control", HeaderValue::from_static("max-age=600"));
    let resp = no_store(resp);
    assert!(!resp.headers().contains_key("surrogate-control"));
    assert_eq!(resp.headers()[header::CACHE_CONTROL], "no-store");
}

/// Review #3371 (before `__Host-`): a parent-domain cookie of the
/// same name can precede the real one. It must not shadow the real session,
/// and two live sessions for the app are ambiguous (fail closed).
#[test]
fn a_parent_domain_app_cookie_cannot_shadow_or_replace_the_session() {
    let now = super::now_secs();
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let n = console.create_at(alice(), None, now).unwrap();
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let mint = |sid: &str, app: &str| {
        let t = mint(&apps, sid, app, now).unwrap();
        redeem(&apps, &t, app, now).unwrap()
    };
    let real = mint(&n.id, "acme");
    let cookie = |v: &str| hdrs(&[("cookie", &format!("{v}; {BIND_COOKIE}={TEST_BINDING}"))]);

    let only = cookie(&format!("{APP_COOKIE}={real}"));
    assert_eq!(apps.lookup_request(&only, "acme").unwrap().0, alice());
    let dup = cookie(&format!("{APP_COOKIE}={real}; {APP_COOKIE}={real}"));
    assert!(apps.lookup_request(&dup, "acme").is_some());
    // Any second distinct value is ambiguous, live or not: fail closed.
    let other = mint(&n.id, "other");
    for second in ["stray", other.as_str()] {
        let two = cookie(&format!("{APP_COOKIE}={second}; {APP_COOKIE}={real}"));
        assert!(apps.lookup_request(&two, "acme").is_none(), "{second}");
    }

    // Review #3371: revoking the browser's own session never switches it to
    // a planted one (another identity's live app session).
    let mallory = console
        .create_at(
            Principal::new("mallory", PrincipalKind::User, "basic").with_namespace("basic"),
            None,
            now,
        )
        .unwrap();
    let planted = mint(&mallory.id, "acme");
    let both = cookie(&format!("{APP_COOKIE}={planted}; {APP_COOKIE}={real}"));
    assert!(apps.lookup_request(&both, "acme").is_none());
    console.remove(&n.id);
    assert!(
        apps.lookup_request(&both, "acme").is_none(),
        "revocation must not switch the browser to the planted identity"
    );
}

/// Review #3371: a `HEAD` (a link checker) never consumes a handoff handle,
/// so the browser's `GET` still uses it.
#[tokio::test]
async fn head_requests_never_consume_a_handoff_token() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let head = |host: &str, path: &str| {
        Request::head(path)
            .header(header::HOST, host)
            .header("sec-fetch-site", "same-origin")
            .header(header::COOKIE, cookie.as_str())
            .body(Body::empty())
            .unwrap()
    };
    let r = send(&app, head(CONSOLE_HOST, "/console/auth/app-handoff/acme")).await;
    assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(login.app_sessions().unwrap().sizes().0, 0, "nothing minted");

    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/auth/app-handoff/acme",
            Some(&cookie),
        ),
    )
    .await;
    let to = location(&r);
    let path = to.strip_prefix(&format!("https://{APP_HOST}")).unwrap();
    let r = send(&app, head(APP_HOST, path)).await;
    assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    let r = send(&app, get(APP_HOST, path, None)).await;
    assert_eq!(
        r.status(),
        StatusCode::SEE_OTHER,
        "the handle is still usable"
    );
}

/// Review #3371: pending handoffs of ended console sessions never lock a
/// live session out of minting.
#[test]
fn stale_handoffs_are_reclaimed_at_capacity() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let mut ended = Vec::new();
    while apps.sizes().0 < MAX_HANDOFFS {
        let s = console.create_at(alice(), None, 1_000).unwrap();
        for _ in 0..MAX_HANDOFFS_PER_SESSION {
            if apps.sizes().0 < MAX_HANDOFFS {
                mint(&apps, &s.id, "acme", 1_000).unwrap();
            }
        }
        ended.push(s.id);
    }
    for id in &ended {
        console.remove(id);
    }
    let live = console.create_at(alice(), None, 1_000).unwrap();
    assert!(mint(&apps, &live.id, "acme", 1_000).is_some());
    assert_eq!(apps.sizes().0, 1, "every stale handoff was reclaimed");
}

/// Review #3371: the bare `/console/app-view/{name}` never carries the
/// path-scoped app cookie, so the app origin canonicalises it to the slash
/// form before the gate, which then authenticates.
#[tokio::test]
async fn bare_app_view_paths_are_canonicalised_before_the_gate() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let console_cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let app_cookie = hand_off(&app, &console_cookie, "acme").await;
    let r = send(&app, get(APP_HOST, "/console/app-view/acme?q=1", None)).await;
    assert_eq!(r.status(), StatusCode::PERMANENT_REDIRECT);
    let to = location(&r);
    assert_eq!(to, "/console/app-view/acme/?q=1");
    let r = send(&app, get(APP_HOST, &to, Some(&app_cookie))).await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(body(r).await, alice().qualified_id());
}

/// Review #3371: without a console session the handoff (inside the app
/// frame) answers a console-frameable page that opens sign-in in a new tab
/// and returns to the app view, not a redirect to the unframeable login.
#[tokio::test]
async fn signed_out_handoff_offers_top_level_sign_in() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/auth/app-handoff/acme", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(r.headers().get(header::LOCATION).is_none());
    assert_eq!(r.headers()[header::X_FRAME_OPTIONS], "SAMEORIGIN");
    let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap()
        .to_string();
    assert!(csp.contains("frame-ancestors 'self'"), "{csp}");
    let page = body(r).await;
    let href = format!(
        "href=\"{}?return=/console/apps/acme\"",
        console_login::LOGIN_PATH
    );
    assert!(page.contains(&href), "{page}");
    assert!(
        page.contains("target=\"_blank\" rel=\"noopener noreferrer\""),
        "{page}"
    );
    // The console frames apps with a sandbox that omits
    // `allow-top-navigation`, so a `_top` link would be blocked even on click.
    assert!(!page.contains("_top"), "{page}");
}

/// Review #3371: signing in again (another account) revokes the session the
/// browser held, so app sessions minted from it stop working at once.
#[tokio::test]
async fn signing_in_again_revokes_the_previous_session() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let console_cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let app_cookie = hand_off(&app, &console_cookie, "acme").await;
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&app_cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let form = Request::post(console_login::LOGIN_PATH)
        .header(header::HOST, CONSOLE_HOST)
        .header(header::ORIGIN, format!("https://{CONSOLE_HOST}"))
        .header("sec-fetch-site", "same-origin")
        .header(header::COOKIE, console_cookie.as_str())
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from("username=alice&password=pw-pw-pw-pw"))
        .unwrap();
    let r = send(&app, form).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert!(
        login.sessions().lookup(&n.id).is_none(),
        "previous session revoked"
    );
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&app_cookie)),
    )
    .await;
    assert_ne!(
        r.status(),
        StatusCode::OK,
        "its app session no longer works"
    );
}

/// Review #3371: with CORS enabled, the origin guard sits outside CORS (as
/// the server mounts it), so a preflight to a non-app route on the app origin
/// is refused instead of answered by the CORS layer.
#[tokio::test]
async fn app_origin_preflights_to_non_app_routes_are_refused_with_cors_on() {
    use tower_http::cors::{Any, CorsLayer};
    let login = login(Some("https://apps.example.com"));
    let app = console_login::apply_login_redirect_only(gated(&login, false), Arc::clone(&login));
    let app = app.layer(
        CorsLayer::new()
            .allow_origin(Any)
            .allow_methods(Any)
            .allow_headers(Any),
    );
    let app = console_login::apply_app_origin_guard(app, &login, true);
    let preflight = |host: &str, path: &str| {
        Request::options(path)
            .header(header::HOST, host)
            .header(header::ORIGIN, "https://apps.example.com")
            .header("access-control-request-method", "POST")
            .body(Body::empty())
            .unwrap()
    };
    for path in ["/v2/topology", "/console/api/x"] {
        let r = send(&app, preflight(APP_HOST, path)).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "{path}");
        assert!(r.headers().get("access-control-allow-origin").is_none());
    }
    // Off the app origin, CORS still answers preflights.
    let r = send(&app, preflight(CONSOLE_HOST, "/v2/topology")).await;
    assert!(r.status().is_success());
}

/// Review #3371 (round 4): the app cookie is `__Host-` (host-only, `Path=/`),
/// so a sibling host cannot plant it, and a plain `nano_app` cookie (which a
/// sibling can set on the parent domain) never authenticates, even carrying
/// a live credential. One browser still holds several apps at once.
#[tokio::test]
async fn only_the_host_only_app_cookie_authenticates() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let acme = hand_off(&app, &cookie, "acme").await;
    assert!(acme.starts_with("__Host-nano_app="), "{acme}");
    let ok = send(&app, get(APP_HOST, "/console/app-view/acme/x", Some(&acme))).await;
    assert_eq!(body(ok).await, alice().qualified_id());

    let value = acme.split_once('=').unwrap().1;
    let legacy = format!("{LEGACY_APP_COOKIE}={value}");
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&legacy)),
    )
    .await;
    assert_ne!(
        r.status(),
        StatusCode::OK,
        "a plain nano_app cookie is ignored"
    );

    // A second app joins the same browser credential; the first stays valid.
    let s = start_handoff_in(&app, &cookie, "other", Some(&acme)).await;
    let r = send(
        &app,
        post_form(
            APP_HOST,
            &redeem_path("other"),
            &redeem_body(&s),
            Some(&acme),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert!(set_cookie(&r, APP_COOKIE).is_none());
    let both = acme.clone();
    for name in ["acme", "other"] {
        let r = send(
            &app,
            get(
                APP_HOST,
                &format!("/console/app-view/{name}/x"),
                Some(&both),
            ),
        )
        .await;
        assert_eq!(body(r).await, alice().qualified_id(), "{name}");
    }
    // The proxied app never sees any gateway cookie.
    let mut h = HeaderMap::new();
    h.insert(
        header::COOKIE,
        format!("{both}; {legacy}; theirs=1").parse().unwrap(),
    );
    assert_eq!(
        console_login::app_cookie_header(&h).as_deref(),
        Some("theirs=1")
    );
}

/// Review #3371 (round 4): redemption is bound to the browser that started
/// the handoff. A token minted for one console user, posted from another
/// browser (no state cookie, or that browser's own state cookie), signs
/// nobody in; the console mints only for the session that started it.
#[tokio::test]
async fn redemption_is_bound_to_the_browser_that_started_it() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let mallory = login
        .sessions()
        .create(
            Principal::new("mallory", PrincipalKind::User, "basic").with_namespace("basic"),
            None,
        )
        .unwrap();
    let mallory = format!("{}={}", session::SESSION_COOKIE, mallory.id);
    let victim = login.sessions().create(alice(), None).unwrap();
    let victim = format!("{}={}", session::SESSION_COOKIE, victim.id);

    // No state cookie at all.
    let s = start_handoff(&app, &mallory, "acme").await;
    let r = send(
        &app,
        post_form(APP_HOST, &redeem_path("acme"), &redeem_body(&s), None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(set_cookie(&r, APP_COOKIE).is_none());

    // The victim's own (live) state cookie does not match mallory's token.
    let theirs = start_handoff(&app, &mallory, "acme").await;
    let own = start_handoff(&app, &victim, "acme").await;
    let r = send(
        &app,
        post_form(
            APP_HOST,
            &redeem_path("acme"),
            &redeem_body(&theirs),
            Some(&own.state),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(set_cookie(&r, APP_COOKIE).is_none());
    // The victim's own handoff still redeems.
    let r = send(
        &app,
        post_form(
            APP_HOST,
            &redeem_path("acme"),
            &redeem_body(&own),
            Some(&own.state),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);

    // Step 3 for another console session than the one that started it.
    let start = "/console/auth/app-handoff/acme";
    let r = send(&app, get(CONSOLE_HOST, start, Some(&mallory))).await;
    let to = location(&r);
    let r = send(
        &app,
        get(
            APP_HOST,
            to.strip_prefix("https://apps.example.com").unwrap(),
            None,
        ),
    )
    .await;
    let back = location(&r);
    let back = back.strip_prefix("https://console.example.com").unwrap();
    let r = send(&app, get(CONSOLE_HOST, back, Some(&victim))).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert!(!body(r).await.contains("token"));
    // ...and the handle is consumed, so mallory cannot finish it either.
    let r = send(&app, get(CONSOLE_HOST, back, Some(&mallory))).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
}

/// Review #3371 (round 4): the redemption token never appears in a URL. It
/// travels only in the `POST` body; a `GET` redemption is refused.
#[tokio::test]
async fn the_handoff_token_never_appears_in_a_url() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let start = "/console/auth/app-handoff/acme";
    let r = send(&app, get(CONSOLE_HOST, start, Some(&cookie))).await;
    let begin = location(&r);
    let r = send(
        &app,
        get(
            APP_HOST,
            begin.strip_prefix("https://apps.example.com").unwrap(),
            None,
        ),
    )
    .await;
    let back = location(&r);
    let path = back.strip_prefix("https://console.example.com").unwrap();
    let r = send(&app, get(CONSOLE_HOST, path, Some(&cookie))).await;
    let token = form_value(&body(r).await, "token");
    for url in [&begin, &back] {
        assert!(!url.contains(&token), "{url}");
    }
    let r = send(
        &app,
        get(
            APP_HOST,
            &format!("{}?token={}", redeem_path("acme"), token),
            None,
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(r.headers()[header::ALLOW], "POST");
}

/// Review #3371 (round 5): overlapping handoffs from one browser cannot
/// clobber each other. Two `begin`s run before either redeems, then the
/// redemptions run in the opposite order; both apps stay reachable, because
/// neither step rewrites browser state (the grants are server-side).
#[tokio::test]
async fn interleaved_handoffs_for_two_apps_both_stay_valid() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let jar = hand_off(&app, &cookie, "first").await;

    let (_, pa) = begin_url(&app, &cookie, "acme").await;
    let (_, pb) = begin_url(&app, &cookie, "other").await;
    let ba = begin(&app, &pa, Some(&jar)).await;
    let bb = begin(&app, &pb, Some(&jar)).await;
    let sa = finish_handoff(&app, &cookie, "acme", ba.0, ba.1).await;
    let sb = finish_handoff(&app, &cookie, "other", bb.0, bb.1).await;
    for (name, s) in [("other", &sb), ("acme", &sa)] {
        let r = send(
            &app,
            post_form(APP_HOST, &redeem_path(name), &redeem_body(s), Some(&jar)),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK, "{name}");
        assert!(set_cookie(&r, APP_COOKIE).is_none(), "{name}");
    }
    for name in ["first", "acme", "other"] {
        let r = send(
            &app,
            get(APP_HOST, &format!("/console/app-view/{name}/x"), Some(&jar)),
        )
        .await;
        assert_eq!(body(r).await, alice().qualified_id(), "{name}");
    }
}

/// Review #3371 (round 5): advancing a handoff keeps its quota slot and its
/// expiry entry, so a stage change at capacity never lets the session exceed
/// its budget, and the expiry queue stays in order (no stale entry is left
/// behind a live one).
#[test]
fn advancing_a_handoff_keeps_its_quota_slot_and_expiry() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let now = 1_000;
    let sid = console.create_at(alice(), None, now).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let mut handles = Vec::new();
    for i in 0..MAX_HANDOFFS_PER_SESSION {
        handles.push(
            apps.mint_at(&sid, "acme", "https://c.example.com", now + i as u64)
                .unwrap(),
        );
    }
    let browser = random_token(32).unwrap();
    let (back, _) = apps
        .bind_at(&handles[0], "acme", &browser, now + 20)
        .unwrap();
    {
        let h = apps.handoffs.lock().unwrap();
        assert_eq!(h.by_token.len(), MAX_HANDOFFS_PER_SESSION);
        let q = h.by_session.values().next().unwrap();
        assert_eq!(q.len(), MAX_HANDOFFS_PER_SESSION);
        let slot = h.handles.get(&digest(&back)).copied();
        assert_eq!(q.front().copied(), slot, "kept its slot");
        let order: Vec<u64> = h.expiry.iter().map(|(at, _)| *at).collect();
        assert!(order.windows(2).all(|w| w[0] <= w[1]), "{order:?}");
        assert_eq!(h.expiry.front().map(|e| e.1), slot);
        assert_eq!(h.handles.len(), MAX_HANDOFFS_PER_SESSION);
    }
    // One more mint at capacity evicts the oldest (the advanced one).
    apps.mint_at(&sid, "acme", "https://c.example.com", now + 21)
        .unwrap();
    assert_eq!(apps.sizes().0, MAX_HANDOFFS_PER_SESSION);
    assert!(apps.issue_at(&back, &sid, "acme", now + 22).is_none());
    // The advanced handoff still expires at its original deadline.
    let (back2, _) = apps
        .bind_at(&handles[1], "acme", &browser, now + 22)
        .unwrap();
    let expired = now + 1 + HANDOFF_TTL_SECS;
    assert!(apps.issue_at(&back2, &sid, "acme", expired).is_none());
}

/// Review #3371 (round 6): two FIRST-TIME handoffs that overlap in one
/// browser (no app cookie yet). The second `begin` reuses the bootstrap
/// credential the first minted for this console session, and both
/// redemptions set the same app credential, so no cookie changes
/// mid-flight; both leave the browser authenticated to both apps under it.
#[tokio::test]
async fn overlapping_first_time_handoffs_without_a_cookie_both_authenticate() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);

    for (a, b) in [("acme", "other"), ("acme", "acme")] {
        let (_, pa) = begin_url(&app, &cookie, a).await;
        let (_, pb) = begin_url(&app, &cookie, b).await;
        let ba = begin(&app, &pa, None).await;
        let bb = begin(&app, &pb, None).await;
        assert_eq!(ba.1, bb.1, "{a}/{b}: overlapping begins set one cookie");
        let boot = bb.1.clone();
        let sa = finish_handoff(&app, &cookie, a, ba.0, ba.1).await;
        let sb = finish_handoff(&app, &cookie, b, bb.0, bb.1).await;
        // Both redemptions set the same app credential (the browser may
        // send it on the second, or not yet: either way it is the same).
        let mut set = Vec::new();
        for (name, s, jar) in [(a, &sa, boot.clone()), (b, &sb, boot.clone())] {
            let r = send(
                &app,
                post_form(APP_HOST, &redeem_path(name), &redeem_body(s), Some(&jar)),
            )
            .await;
            assert_eq!(r.status(), StatusCode::OK, "{a}/{b}: redeem {name}");
            let c = set_cookie(&r, APP_COOKIE).expect("first-time redemption sets it");
            set.push(c.split(';').next().unwrap().to_string());
        }
        assert_eq!(
            set[0], set[1],
            "{a}/{b}: overlapping redemptions set one cookie"
        );
        let jar = with_binding(&set[0], &boot);
        // The bootstrap credential alone reaches no app.
        let r = send(
            &app,
            get(APP_HOST, &format!("/console/app-view/{a}/x"), Some(&boot)),
        )
        .await;
        assert_ne!(
            r.status(),
            StatusCode::OK,
            "{a}/{b}: bootstrap authorizes nothing"
        );
        for name in [a, b] {
            let r = send(
                &app,
                get(APP_HOST, &format!("/console/app-view/{name}/x"), Some(&jar)),
            )
            .await;
            assert_eq!(body(r).await, alice().qualified_id(), "{a}/{b}: {name}");
        }
    }
}

/// The credential reused by first-time `begin`s is scoped to one console
/// session and to the handoff TTL, and redemption accepts only the exact
/// credential a handoff is bound to.
#[test]
fn first_time_credential_is_reused_only_within_its_console_session_and_ttl() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let now = 1_000;
    let s1 = console.create_at(alice(), None, now).unwrap().id;
    let s2 = console.create_at(alice(), None, now).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let mint = |s: &str, at| {
        apps.mint_at(s, "acme", "https://c.example.com", at)
            .unwrap()
    };
    let (h1, h2, h3) = (mint(&s1, now), mint(&s1, now), mint(&s2, now));
    let (b1, _, c1) = apps.bind_new_at(&h1, "acme", now).unwrap();
    let (b2, _, c2) = apps.bind_new_at(&h2, "acme", now + 1).unwrap();
    let (_b3, _, c3) = apps.bind_new_at(&h3, "acme", now).unwrap();
    // Same console session: reused. Another console session: its own.
    assert_eq!(c1, c2);
    assert_ne!(c1, c3);
    // A token redeems only with the exact bound credential.
    let t1 = apps.issue_at(&b1, &s1, "acme", now + 1).unwrap();
    assert!(apps.redeem_at(&t1, "acme", &c3, now + 1).is_none());
    let t2 = apps.issue_at(&b2, &s1, "acme", now + 1).unwrap();
    assert!(apps.redeem_at(&t2, "acme", &c2, now + 1).is_some());
    // Each reuse extends it, so a begin within the TTL of the LAST reuse
    // still gets it...
    let later = now + 1 + HANDOFF_TTL_SECS - 1;
    let h4 = mint(&s1, later);
    let (_, _, c4) = apps.bind_new_at(&h4, "acme", later).unwrap();
    assert_eq!(c1, c4);
    // ...and one past it gets a new credential.
    let lapsed = later + HANDOFF_TTL_SECS;
    let h5 = mint(&s1, lapsed);
    let (_, _, c5) = apps.bind_new_at(&h5, "acme", lapsed).unwrap();
    assert_ne!(c1, c5);
    // An unknown handle binds nothing and reveals no credential.
    assert!(apps.bind_new_at("nope", "acme", lapsed).is_none());
}

/// Review #3371 (round 6): with no session handle captured, the app cookie
/// is dropped before the gate (so a grant redeemed in between cannot admit a
/// connection with no revocation handle); other cookies are kept.
#[test]
fn strip_app_cookie_drops_only_the_app_credential() {
    let mut h = HeaderMap::new();
    h.append(
        header::COOKIE,
        HeaderValue::from_str(&format!("a=1; {APP_COOKIE}=x; b=2")).unwrap(),
    );
    h.append(
        header::COOKIE,
        HeaderValue::from_str(&format!("{APP_COOKIE}=y")).unwrap(),
    );
    console_login::strip_app_cookie(&mut h);
    assert!(single_app_cookie(&h).is_none());
    assert_eq!(h.get_all(header::COOKIE).iter().count(), 1);
    assert_eq!(h[header::COOKIE], "a=1; b=2");
    let mut only = HeaderMap::new();
    only.insert(
        header::COOKIE,
        HeaderValue::from_str(&format!("{APP_COOKIE}=x")).unwrap(),
    );
    console_login::strip_app_cookie(&mut only);
    assert!(only.get(header::COOKIE).is_none());
}

/// Review #3371 (round 7): the app grant is mutable, so the gate and the
/// revocation handle must not resolve it separately. The provider admits
/// only under the console session the login layer pinned as the request's
/// revocation handle: a grant that now resolves to another session (a
/// concurrent handoff rebound it after capture), or a request with no
/// captured handle, abstains.
#[test]
fn app_admission_is_pinned_to_the_captured_session() {
    let now = super::now_secs();
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let s1 = console.create_at(alice(), None, now).unwrap().id;
    let s2 = console.create_at(alice(), None, now).unwrap().id;
    let apps = Arc::new(AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    ));
    let t = mint(&apps, &s1, "acme", now).unwrap();
    let id = redeem(&apps, &t, "acme", now).unwrap();
    let headers = hdrs(&[
        ("host", APP_HOST),
        ("sec-fetch-site", "same-origin"),
        (
            "cookie",
            &format!("{APP_COOKIE}={id}; {BIND_COOKIE}={TEST_BINDING}"),
        ),
    ]);
    let provider = AppSessionProvider {
        sessions: Arc::clone(&apps),
    };
    let path = "/console/app-view/acme/x";
    let k1 = session::SessionKey::of(&s1);
    let k2 = session::SessionKey::of(&s2);
    let admit = |pin: Option<session::SessionKey>| {
        let parts = RequestParts::new(&headers, None, path, None).with_pinned_session(pin);
        provider.authenticate(&parts)
    };
    assert!(matches!(admit(Some(k1)), Some(Ok(p)) if p == alice()));
    assert!(admit(Some(k2)).is_none(), "grant of another session");
    assert!(admit(None).is_none(), "no captured revocation handle");
}

/// Review #3371 (round 7): `begin` reuses the browser's app cookie only when
/// it holds a grant of the console session starting the handoff. A value
/// planted by app code (never issued) or one issued to an earlier, revoked
/// console session is ignored: the handoff binds to a bootstrap credential,
/// and the redemption sets a fresh gateway-minted app credential.
#[tokio::test]
async fn begin_never_binds_an_unissued_or_revoked_credential() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    // Planted: a value the gateway never issued.
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let planted = format!("{APP_COOKIE}=attacker-known-value");
    let (_, path) = begin_url(&app, &cookie, "acme").await;
    let (back, state) = begin(&app, &path, Some(&planted)).await;
    assert_ne!(state, planted, "a bootstrap credential is set");
    let s = finish_handoff(&app, &cookie, "acme", back, state.clone()).await;
    let redeem = |jar: String| {
        let body = redeem_body(&s);
        let app = app.clone();
        async move {
            send(
                &app,
                post_form(APP_HOST, &redeem_path("acme"), &body, Some(&jar)),
            )
            .await
        }
    };
    // The planted value alone does not redeem (the token is consumed).
    assert_eq!(
        redeem(planted.clone()).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let jar = hand_off(&app, &cookie, "acme").await;
    assert_ne!(jar, planted);
    assert!(jar.starts_with(&format!("{APP_COOKIE}=")), "{jar}");
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&planted)),
    )
    .await;
    assert_ne!(r.status(), StatusCode::OK, "the planted value has no grant");

    // Revoked: a credential issued to an ended console session is not
    // revived by the next session's handoff.
    assert!(login.sessions().remove(&n.id));
    let m = login.sessions().create(alice(), None).unwrap();
    let cookie2 = format!("{}={}", session::SESSION_COOKIE, m.id);
    let (_, path) = begin_url(&app, &cookie2, "acme").await;
    let (back, state) = begin(&app, &path, Some(&jar)).await;
    assert_ne!(
        state, jar,
        "a revoked credential gets a bootstrap credential"
    );
    let s2 = finish_handoff(&app, &cookie2, "acme", back, state.clone()).await;
    let r = send(
        &app,
        post_form(
            APP_HOST,
            &redeem_path("acme"),
            &redeem_body(&s2),
            Some(&state),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let renewed = set_cookie(&r, APP_COOKIE).expect("a revoked credential is replaced");
    let renewed = renewed.split(';').next().unwrap().to_string();
    assert_ne!(renewed, jar);
    let r = send(&app, get(APP_HOST, "/console/app-view/acme/x", Some(&jar))).await;
    assert_ne!(
        r.status(),
        StatusCode::OK,
        "the old credential stays invalid"
    );
}

/// Review #3371 (round 13): `begin` never hands out a credential carrying a
/// grant. A browser that obtains a console session's `begin` link (and so its
/// bootstrap credential) but never completes the console step holds nothing
/// usable, even after the console session's own browser redeems handoffs
/// bound to the same bootstrap credential.
#[tokio::test]
async fn begin_never_hands_out_a_credential_with_grants() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    // The victim's browser completes a first-time handoff.
    let jar = hand_off(&app, &cookie, "acme").await;
    // Another browser runs `begin` for a handoff of the same console session
    // (a leaked link) and is refused at the console step it cannot pass.
    let (_, path) = begin_url(&app, &cookie, "acme").await;
    let (_, other) = begin(&app, &path, None).await;
    assert!(other.starts_with(&format!("{BOOT_COOKIE}=")), "{other}");
    // Then the victim hands off again, without its app cookie (cleared), so
    // its handoff binds to the same bootstrap credential.
    let (_, path) = begin_url(&app, &cookie, "acme").await;
    let (back, state) = begin(&app, &path, None).await;
    assert_eq!(state, other, "same console session: same bootstrap");
    let s = finish_handoff(&app, &cookie, "acme", back, state.clone()).await;
    let r = send(
        &app,
        post_form(
            APP_HOST,
            &redeem_path("acme"),
            &redeem_body(&s),
            Some(&state),
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    let granted = set_cookie(&r, APP_COOKIE).expect("app credential set at redeem");
    let granted = with_binding(granted.split(';').next().unwrap(), &state);
    for (who, c) in [("victim", &granted), ("victim (first)", &jar)] {
        let r = send(&app, get(APP_HOST, "/console/app-view/acme/x", Some(c))).await;
        assert_eq!(r.status(), StatusCode::OK, "{who}");
    }
    // The other browser holds only the bootstrap credential: no access.
    let r = send(
        &app,
        get(APP_HOST, "/console/app-view/acme/x", Some(&other)),
    )
    .await;
    assert_ne!(r.status(), StatusCode::OK, "bootstrap authorizes nothing");
}

/// Review #3371 (round 7): a same-origin form POST under `no-referrer` sends
/// `Origin: null`; Fetch Metadata `same-origin` admits it, nothing else does.
#[test]
fn app_provenance_admits_null_origin_only_with_same_origin_fetch_metadata() {
    let o = "https://apps.example.com";
    assert!(app_provenance(
        &hdrs(&[("origin", "null"), ("sec-fetch-site", "same-origin")]),
        o
    ));
    for site in ["none", "same-site", "cross-site"] {
        assert!(
            !app_provenance(&hdrs(&[("origin", "null"), ("sec-fetch-site", site)]), o),
            "{site}"
        );
    }
    assert!(!app_provenance(
        &hdrs(&[("origin", "null"), ("referer", "https://apps.example.com/")]),
        o
    ));
}

/// Review #3371 (round 7): without `Sec-Fetch-Site`, a handoff whose
/// `Referer` names another origin gets the confirmation page, not a handoff.
#[test]
fn console_provenance_without_fetch_metadata_checks_the_referer() {
    let c = "https://console.example.com";
    // Review #3371 (round 11): no Fetch Metadata and no Referer proves
    // nothing (a sibling page can suppress its referrer): confirm first.
    assert!(!console_provenance(&hdrs(&[]), c));
    assert!(console_provenance(&hdrs(&[("sec-fetch-site", "none")]), c));
    assert!(console_provenance(
        &hdrs(&[("referer", "https://console.example.com/console/apps/acme")]),
        c
    ));
    for r in [
        "https://apps.example.com/",
        "https://console.example.com.evil.test/",
        "http://console.example.com/",
    ] {
        assert!(!console_provenance(&hdrs(&[("referer", r)]), c), "{r}");
    }
    assert!(!console_provenance(
        &hdrs(&[("sec-fetch-site", "same-site"), ("referer", c)]),
        c
    ));
}

/// Review #3371 (round 7): NGINX's `X-Accel-Expires` overrides
/// `Cache-Control` in its proxy cache, so the gateway strips it.
#[test]
fn x_accel_expires_is_stripped_with_the_cache_policy() {
    assert!(TARGETED_CACHE_HEADERS.contains(&"x-accel-expires"));
    let mut h = HeaderMap::new();
    h.insert("x-accel-expires", HeaderValue::from_static("600"));
    set_cache_policy(&mut h, HeaderValue::from_static("no-store"));
    assert!(!h.contains_key("x-accel-expires"));
}

/// Review #3371 (round 7): the redemption form keeps a bookmarked deep
/// link's fragment, which a form POST would otherwise drop.
#[test]
fn redeem_form_carries_the_fragment_into_next() {
    use base64::Engine as _;
    assert!(REDEEM_SCRIPT.contains("location.hash"));
    let r = redeem_form(
        "https://apps.example.com",
        "acme",
        "t",
        "/console/app-view/acme/",
    );
    let hash =
        base64::engine::general_purpose::STANDARD.encode(Sha256::digest(REDEEM_SCRIPT.as_bytes()));
    let csp = r.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap();
    assert!(csp.contains(&format!("'sha256-{hash}'")), "{csp}");
}

/// Review #3371 (round 7): an app origin without a console login cannot be
/// enforced (no origin guard), so the configuration is refused at startup.
#[test]
fn app_origin_without_console_login_is_refused() {
    let mut cfg = SecurityConfig::default();
    cfg.console.app_origin = Some("https://apps.example.com".into());
    assert!(ConsoleLogin::from_config(&cfg, None, None, &[]).is_err());
    cfg.console.app_origin = None;
    assert!(
        ConsoleLogin::from_config(&cfg, None, None, &[])
            .unwrap()
            .is_none()
    );
}

/// Review #3371 (round 12): with app isolation, a password sign-in revokes
/// the browser's existing session, so it applies the session provenance
/// rule: a cross-origin `Referer` alone (or no provenance at all) cannot
/// sign in, and the existing session is kept.
#[tokio::test]
async fn isolated_sign_in_requires_session_provenance() {
    let login = login(Some("https://apps.example.com"));
    let app = console_login::router(login.clone());
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    for referer in [
        Some("https://apps.example.com/console/app-view/acme/"),
        None,
    ] {
        let mut b = Request::post(console_login::LOGIN_PATH)
            .header(header::HOST, CONSOLE_HOST)
            .header(header::COOKIE, cookie.as_str())
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        if let Some(r) = referer {
            b = b.header(header::REFERER, r);
        }
        let r = send(
            &app,
            b.body(Body::from("username=alice&password=pw-pw-pw-pw"))
                .unwrap(),
        )
        .await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN, "{referer:?}");
        assert!(login.sessions().lookup(&n.id).is_some(), "session kept");
    }
}

/// Review #3371 (round 7): without app isolation, signing in again leaves
/// the previous session live (its open streams are not disconnected).
#[tokio::test]
async fn signing_in_again_without_isolation_keeps_the_previous_session() {
    let login = login(None);
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let console_cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let form = Request::post(console_login::LOGIN_PATH)
        .header(header::HOST, CONSOLE_HOST)
        .header(header::ORIGIN, format!("https://{CONSOLE_HOST}"))
        .header("sec-fetch-site", "same-origin")
        .header(header::COOKIE, console_cookie.as_str())
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from("username=alice&password=pw-pw-pw-pw"))
        .unwrap();
    let r = send(&app, form).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert!(
        login.sessions().lookup(&n.id).is_some(),
        "previous session kept"
    );
}

#[test]
fn origins_compare_with_default_ports_on_one_side_only() {
    for (url, origin) in [
        (
            "https://console.example.com:443/x",
            "https://console.example.com",
        ),
        (
            "https://console.example.com/x",
            "https://console.example.com:443",
        ),
        (
            "HTTPS://Console.Example.com?q",
            "https://console.example.com",
        ),
        ("http://localhost:80", "http://localhost"),
        (
            "https://console.example.com:8443/",
            "https://console.example.com:8443",
        ),
    ] {
        assert!(same_origin_url(url, origin), "{url} vs {origin}");
    }
    for (url, origin) in [
        (
            "https://console.example.com:8443/",
            "https://console.example.com",
        ),
        ("http://console.example.com/", "https://console.example.com"),
        (
            "https://console.example.com.evil.com/",
            "https://console.example.com",
        ),
        (
            "https://u@console.example.com/",
            "https://console.example.com",
        ),
        ("ftp://console.example.com/", "ftp://console.example.com"),
        ("not a url", "https://console.example.com"),
    ] {
        assert!(!same_origin_url(url, origin), "{url} vs {origin}");
    }
    // Without Fetch Metadata, a Referer with the default port on one side only
    // is the console origin, not a cross-origin start.
    let mut h = HeaderMap::new();
    h.insert(
        header::REFERER,
        "https://console.example.com:443/console/".parse().unwrap(),
    );
    assert!(console_provenance(&h, "https://console.example.com"));
    let mut h = HeaderMap::new();
    h.insert(
        header::REFERER,
        "https://console.example.com/console/".parse().unwrap(),
    );
    assert!(console_provenance(&h, "https://console.example.com:443"));
    let mut h = HeaderMap::new();
    h.insert(
        header::ORIGIN,
        "https://apps.example.com:443".parse().unwrap(),
    );
    assert!(app_provenance(&h, "https://apps.example.com"));
}

#[test]
fn debug_never_prints_first_time_app_cookies() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let n = console.create_at(alice(), None, 1_000).unwrap();
    let h = apps
        .mint_at(&n.id, "acme", "https://console.example.com", 1_000)
        .unwrap();
    let (_, _, cred, set) = apps.bind_begin_at(&h, "acme", None, 1_000).unwrap();
    assert!(set);
    let dump = format!("{apps:?}");
    assert!(!dump.contains(&cred), "fresh app cookie in Debug output");
    assert!(!dump.contains(&n.id), "console cookie in Debug output");
}

/// Review #3371: the app hostname is reserved on every port. Browsers share
/// cookies across ports, so `apps.example.com:8443` must not fall through to
/// the console routes.
#[tokio::test]
async fn app_host_on_another_port_is_misdirected_not_console() {
    use axum::routing::any;
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(1_000)));
    let apps = Arc::new(AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        console,
    ));
    let app = axum::Router::new()
        .route("/{*rest}", any(|| async { "console" }))
        .layer(axum::middleware::from_fn_with_state(
            OriginGuard {
                apps,
                serves_app_view: true,
            },
            origin_guard,
        ));
    for path in ["/console/", "/v2/topology", "/console/app-view/acme/x"] {
        let req = Request::get(path)
            .header(header::HOST, "apps.example.com:8443")
            .body(Body::empty())
            .unwrap();
        let r = send(&app, req).await;
        assert_eq!(r.status(), StatusCode::MISDIRECTED_REQUEST, "{path}");
    }
    // The console host on any port is unaffected.
    let req = Request::get("/console/")
        .header(header::HOST, CONSOLE_HOST)
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&app, req).await.status(), StatusCode::OK);
}

/// Review #3371 (round 13): the console-origin redirect of an app-view
/// request into the handoff stays on the console origin, so it keeps a
/// same-origin referrer (the handoff's provenance signal without Fetch
/// Metadata); the cross-host hops keep `no-referrer`.
#[tokio::test]
async fn app_view_redirect_into_the_handoff_keeps_a_same_origin_referrer() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let n = login.sessions().create(alice(), None).unwrap();
    let cookie = format!("{}={}", session::SESSION_COOKIE, n.id);
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/app-view/acme/x", Some(&cookie)),
    )
    .await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert!(location(&r).starts_with(HANDOFF_PREFIX), "{}", location(&r));
    assert_eq!(r.headers()[header::REFERRER_POLICY], "same-origin");
    // Step 1 sends the browser to another host: no referrer.
    let start = format!("{HANDOFF_PREFIX}acme?next=%2Fconsole%2Fapp-view%2Facme%2Fx");
    let r = send(&app, get(CONSOLE_HOST, &start, Some(&cookie))).await;
    assert_eq!(r.status(), StatusCode::SEE_OTHER);
    assert_eq!(r.headers()[header::REFERRER_POLICY], "no-referrer");
}

/// #3747: handoff and first-time credential deadlines are monotonic. A wall
/// clock stepped backward while elapsed time advances past the TTL never
/// keeps an unused handoff (or its first-time bootstrap) valid.
#[test]
fn handoff_deadlines_ignore_a_wall_clock_stepped_backward() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let sid = console.create_at(alice(), None, 5_000).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let at = |wall, mono| Now { wall, mono };
    let h = apps
        .mint(&sid, "acme", "https://c.example.com", at(5_000, 100))
        .unwrap();
    // Wall time rolled back an hour; elapsed time is past the TTL.
    let rolled = at(5_000 - 3_600, 100 + HANDOFF_TTL_SECS);
    assert_eq!(
        apps.bind_begin(&h, "acme", None, Some(TEST_BINDING), rolled),
        Err(BindRefusal::Invalid),
        "expired by elapsed time"
    );
    // Within the TTL by elapsed time, even with the wall clock rolled back.
    let h = apps
        .mint(&sid, "acme", "https://c.example.com", rolled)
        .unwrap();
    let Bound {
        cred: boot,
        boot: is_boot,
        ..
    } = apps
        .bind_begin(
            &h,
            "acme",
            None,
            Some(TEST_BINDING),
            at(5_000 - 3_600, 101 + HANDOFF_TTL_SECS),
        )
        .unwrap();
    assert!(is_boot);
    // The first-time bootstrap lapses by elapsed time too.
    let later = at(1_000, 100 + 3 * HANDOFF_TTL_SECS);
    let h = apps
        .mint(&sid, "acme", "https://c.example.com", later)
        .unwrap();
    let boot2 = apps
        .bind_begin(&h, "acme", None, Some(TEST_BINDING), later)
        .unwrap()
        .cred;
    assert_ne!(boot, boot2, "a lapsed bootstrap is never reused");
}

/// #3747: deadlines are assigned under the queue lock from a reading no
/// earlier than any before it, so the expiry queue stays in order even when
/// a caller's clock reading is older than one already used.
#[test]
fn handoff_expiry_queue_stays_ordered_under_out_of_order_readings() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let sid = console.create_at(alice(), None, 5_000).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    for mono in [50, 40, 60, 10] {
        apps.mint(
            &sid,
            "acme",
            "https://c.example.com",
            Now { wall: 5_000, mono },
        )
        .unwrap();
    }
    let h = apps.handoffs.lock().unwrap();
    let deadlines: Vec<u64> = h.expiry.iter().map(|(at, _)| *at).collect();
    let mut sorted = deadlines.clone();
    sorted.sort_unstable();
    assert_eq!(deadlines, sorted);
}

/// Runs a whole handoff for console session `sid` at `console_origin` from a
/// browser holding app credential `existing`; returns the credential granted.
fn handoff_from(
    apps: &AppSessions,
    sid: &str,
    console_origin: &str,
    existing: Option<&str>,
    now: u64,
) -> Result<String, BindRefusal> {
    let binding = TEST_BINDING;
    let h = apps.mint_at(sid, "acme", console_origin, now).unwrap();
    let Bound {
        back, cred, boot, ..
    } = apps.bind_begin(&h, "acme", existing, Some(binding), Now::same(now))?;
    let token = apps.issue_at(&back, sid, "acme", now).unwrap();
    let (granted, _) = if boot {
        apps.redeem_with(
            &token,
            "acme",
            existing,
            Some(&cred),
            Some(binding),
            Now::same(now),
        )
    } else {
        apps.redeem_with(
            &token,
            "acme",
            Some(&cred),
            None,
            Some(binding),
            Now::same(now),
        )
    }
    .unwrap();
    Ok(granted)
}

/// #3747: one browser signed in to two console hostnames shares one
/// app-origin credential. Opening an app from the second console must never
/// replace it, so an app frame still open in the first console can never
/// act as the second console's account.
#[test]
fn a_second_console_hostname_cannot_take_over_the_app_credential() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let a = console.create_at(alice(), None, 1_000).unwrap().id;
    let b = console.create_at(alice(), None, 1_000).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let cred = handoff_from(&apps, &a, "https://one.example.com", None, 1_000).unwrap();
    let (_, key_a) = apps.lookup_at(&cred, "acme", 1_000).unwrap();
    assert_eq!(
        handoff_from(&apps, &b, "https://two.example.com", Some(&cred), 1_001),
        Err(BindRefusal::OtherConsole("https://one.example.com".into()))
    );
    let (_, still) = apps.lookup_at(&cred, "acme", 1_001).unwrap();
    assert_eq!(still, key_a, "the first console's frame keeps its account");

    // Once the first console session ends, the second may take over.
    console.remove(&a);
    let next = handoff_from(&apps, &b, "https://two.example.com", Some(&cred), 1_002).unwrap();
    assert_ne!(next, cred);
    // A new session on the same console hostname (re-login) is not refused.
    let c = console.create_at(alice(), None, 1_003).unwrap().id;
    assert!(handoff_from(&apps, &c, "https://two.example.com", Some(&next), 1_003).is_ok());
}

/// #3747: a signed-out deep link carries its validated landing path through
/// sign-in to the SPA's app view; the app root and anything outside the
/// app's namespace return to the bare app view.
#[test]
fn signed_out_return_carries_the_validated_deep_link() {
    assert_eq!(
        signed_out_return(
            "acme",
            "/console/app-view/acme/orders/7?tab=a&x=https://e.example.com#/r"
        ),
        "/console/apps/acme?next=%2Fconsole%2Fapp-view%2Facme%2Forders%2F7%3Ftab%3Da%26x%3Dhttps%3A%2F%2Fe.example.com%23%2Fr"
    );
    assert_eq!(
        signed_out_return("acme", "/console/app-view/acme/"),
        "/console/apps/acme"
    );
    for bad in [
        "/console/app-view/other/x",
        "/console/auth/logout",
        "/console/app-view/acme/../../api",
        "//evil.example.com/",
    ] {
        assert_eq!(
            signed_out_return("acme", bad),
            "/console/apps/acme",
            "{bad}"
        );
    }
}

#[tokio::test]
async fn signed_out_handoff_returns_to_the_deep_link() {
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let r = send(
        &app,
        get(
            CONSOLE_HOST,
            "/console/auth/app-handoff/acme?next=%2Fconsole%2Fapp-view%2Facme%2Forders%2F7",
            None,
        ),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let page = body(r).await;
    let ret = console_login::query_encode(
        "/console/apps/acme?next=%2Fconsole%2Fapp-view%2Facme%2Forders%2F7",
    );
    assert!(page.contains(&html_escape(&ret)), "{page}");
}

/// #3747: a deep link whose percent-encoded return exceeds the login
/// return budget keeps the app selected instead of falling back to the
/// default console route; one just inside the budget is carried whole.
#[test]
fn signed_out_return_budgets_the_encoded_deep_link() {
    let base = "/console/app-view/acme/";
    let fixed = "/console/apps/acme?next=".len() + "%2Fconsole%2Fapp-view%2Facme%2F".len();
    let fit = (console_login::MAX_RETURN_LEN - fixed) / 3;
    let ok = format!("{base}{}", "~".repeat(fit * 3));
    let r = signed_out_return("acme", &ok);
    assert!(r.starts_with("/console/apps/acme?next="), "{r}");
    assert!(r.len() <= console_login::MAX_RETURN_LEN);
    // `?` encodes to three bytes: 2000 of them blow the budget, yet the
    // destination itself is within `sanitize_next`'s limit.
    let long = format!("{base}x{}", "?".repeat(2000));
    assert_eq!(sanitize_next("acme", Some(&long)), long);
    assert_eq!(signed_out_return("acme", &long), "/console/apps/acme");
}

/// #3747: the signed-out sign-in page carries the frame's URL fragment into
/// the nested `next` with a script its CSP allows by hash, alone.
#[tokio::test]
async fn sign_in_page_preserves_the_fragment_with_a_hashed_script() {
    use base64::Engine as _;
    let login = login(Some("https://apps.example.com"));
    let app = gateway(&login);
    let r = send(
        &app,
        get(CONSOLE_HOST, "/console/auth/app-handoff/acme", None),
    )
    .await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    let csp = r
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let page = body(r).await;
    let script = sign_in_script();
    assert!(script.contains("location.hash"));
    assert!(
        page.contains(&format!("<script>{script}</script>")),
        "{page}"
    );
    let hash = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(script.as_bytes()));
    assert!(
        csp.contains(&format!("script-src 'sha256-{hash}';")),
        "{csp}"
    );
    assert!(csp.contains("default-src 'none'"), "{csp}");
    assert!(
        page.contains("data-next=\"/console/app-view/acme/\""),
        "{page}"
    );
    assert!(page.contains("data-base=\"/console/apps/acme\""), "{page}");
}

/// Runs steps 1–2 of a first-time handoff for console session `sid` at
/// `console_origin` from a browser presenting binding `binding` (`None`: it
/// has none); returns the return handle, the bootstrap credential and the
/// binding the browser ends up with.
fn first_begin(
    apps: &AppSessions,
    sid: &str,
    console_origin: &str,
    binding: Option<&str>,
    now: u64,
) -> Result<(String, String, String), BindRefusal> {
    let h = apps.mint_at(sid, "acme", console_origin, now).unwrap();
    let b = apps.bind_begin(&h, "acme", None, binding, Now::same(now))?;
    assert!(
        b.boot,
        "a browser without an app credential gets a bootstrap"
    );
    let bound = b
        .set_binding
        .clone()
        .or(binding.map(str::to_string))
        .unwrap();
    Ok((b.back, b.cred, bound))
}

/// The session a jar of app credential `cred` and binding `binding` acts as.
fn acts_as(apps: &AppSessions, cred: &str, binding: &str) -> Option<SessionKey> {
    let h = hdrs(&[(
        "cookie",
        &format!("{APP_COOKIE}={cred}; {BIND_COOKIE}={binding}"),
    )]);
    apps.lookup_request(&h, "acme").map(|(_, k)| k)
}

/// #3747 (review): a first-time handoff from a second console hostname is
/// refused while the browser's binding is claimed by a pending first-time
/// handoff of another live console session, before either has redeemed.
#[test]
fn a_pending_first_time_handoff_claims_the_browser_binding() {
    let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
    let a = console.create_at(alice(), None, 1_000).unwrap().id;
    let b = console.create_at(alice(), None, 1_000).unwrap().id;
    let apps = AppSessions::new(
        AppOrigin::parse("https://apps.example.com").unwrap(),
        Arc::clone(&console),
    );
    let (_, _, x) = first_begin(&apps, &a, "https://one.example.com", None, 1_000).unwrap();
    assert_eq!(
        first_begin(&apps, &b, "https://two.example.com", Some(&x), 1_001),
        Err(BindRefusal::OtherConsole("https://one.example.com".into()))
    );
    // The same console hostname (another tab) shares it.
    let c = console.create_at(alice(), None, 1_001).unwrap().id;
    assert!(first_begin(&apps, &c, "https://one.example.com", Some(&x), 1_001).is_ok());
    // The claim lapses with its handoffs, or when its session ends.
    let later = 1_002 + HANDOFF_TTL_SECS;
    assert!(first_begin(&apps, &b, "https://two.example.com", Some(&x), later).is_ok());
    let (_, _, y) = first_begin(&apps, &a, "https://one.example.com", None, later).unwrap();
    console.remove(&a);
    assert!(first_begin(&apps, &b, "https://two.example.com", Some(&y), later).is_ok());
}

/// #3747 (review): two first-time handoffs from two console hostnames that
/// overlap so tightly that neither `begin` saw the other's binding cookie.
/// Whatever order the redemptions complete in, and whichever cookies the
/// browser ends up holding, no jar ever acts as the other console's
/// account: a credential works only alongside its own binding.
#[test]
fn overlapping_first_time_handoffs_from_two_origins_never_switch_accounts() {
    for b_first in [false, true] {
        let console = Arc::new(SessionStore::new(std::time::Duration::from_secs(10_000)));
        let a = console.create_at(alice(), None, 1_000).unwrap().id;
        let b = console.create_at(alice(), None, 1_000).unwrap().id;
        let apps = AppSessions::new(
            AppOrigin::parse("https://apps.example.com").unwrap(),
            Arc::clone(&console),
        );
        let ka = SessionKey::of(&a);
        let kb = SessionKey::of(&b);
        let (back_a, boot_a, x) =
            first_begin(&apps, &a, "https://one.example.com", None, 1_000).unwrap();
        let (back_b, boot_b, y) =
            first_begin(&apps, &b, "https://two.example.com", None, 1_000).unwrap();
        assert_ne!(x, y);
        let ta = apps.issue_at(&back_a, &a, "acme", 1_001).unwrap();
        let tb = apps.issue_at(&back_b, &b, "acme", 1_001).unwrap();
        let redeem = |t: &str, existing: Option<&str>, boot: &str, bind: &str| {
            apps.redeem_with(
                t,
                "acme",
                existing,
                Some(boot),
                Some(bind),
                Now::same(1_002),
            )
            .map(|(c, _)| c)
        };
        // A redemption carrying another browser binding is refused.
        let wrong = apps.issue_at(
            &first_begin(&apps, &a, "https://one.example.com", Some(&x), 1_001)
                .unwrap()
                .0,
            &a,
            "acme",
            1_001,
        );
        assert!(redeem(&wrong.unwrap(), None, &boot_a, &y).is_none());
        let (cred_a, cred_b) = if b_first {
            let cb = redeem(&tb, None, &boot_b, &y).unwrap();
            // A's request now carries B's credential: setting A's would switch
            // B's open frame to A, so it is refused.
            assert!(redeem(&ta, Some(&cb), &boot_a, &x).is_none());
            (None, Some(cb))
        } else {
            // B's redemption was already in flight without A's credential.
            let ca = redeem(&ta, None, &boot_a, &x).unwrap();
            let cb = redeem(&tb, None, &boot_b, &y).unwrap();
            (Some(ca), Some(cb))
        };
        for (cred, own) in [(cred_a, ka), (cred_b, kb)] {
            let Some(cred) = cred else { continue };
            for bind in [&x, &y] {
                if let Some(k) = acts_as(&apps, &cred, bind) {
                    assert_eq!(k, own, "b_first={b_first}: never the other account");
                }
            }
        }
        assert!(acts_as(&apps, "unknown", &x).is_none());
    }
}

/// #3747: the binding cookie is a gateway cookie (never forwarded to an
/// app) and is host-only, long-lived and HttpOnly.
#[test]
fn the_binding_cookie_is_host_only_and_never_forwarded() {
    assert!(console_login::GATEWAY_COOKIES.contains(&BIND_COOKIE));
    assert!(BIND_COOKIE.starts_with("__Host-"));
    let set = bind_cookie("v");
    for attr in ["HttpOnly", "Secure", "SameSite=Lax", "Path=/;", "Max-Age="] {
        assert!(set.contains(attr), "{set}");
    }
    assert!(!set.contains("Domain"), "{set}");
}
