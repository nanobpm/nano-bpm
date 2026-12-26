//! The single security choke point of the gateway (epic #2533).
//!
//! Every inbound surface goes through [`SecurityGate`]: REST calls, the Falcon
//! WebSocket upgrade (the [`Principal`] it admitted is kept for the session and
//! each frame is authorized with [`authorize_frame`]), `/metrics` (optionally
//! exempt via `[security.metrics] exempt`) and the console, which is merged
//! into the same router and so is gated by the same layer.
//!
//! Authentication is the provider chain (`nano_server_net::security`);
//! authorization is `authorizer::from_config` when
//! `[security.authorizations] enabled`, else [`AllowAuthenticated`]. Both
//! decisions use the route/frame vocabulary of [`crate::security_mapping`].

use std::net::IpAddr;
use std::sync::{Arc, OnceLock};

use axum::http::Method;
use nano_falcon_protocol::ClientFrame;
use nano_server_net::secret::{ClusterSecretProvider, SharedClusterSecrets};
use nano_server_net::security::authz::{
    AllowAuthenticated, Authorizer, Decision, Resource, ResourceType,
};
use nano_server_net::security::config::{AuthorizationsSection, FileConfig};
use nano_server_net::security::console_login::{self, ConsoleLogin};
use nano_server_net::security::gate::GateVerdictOr;
use nano_server_net::security::gate::{GateVerdict, RequestGate, authenticate_and_record};
use nano_server_net::security::loopback::{EXEMPT_NAME, ExemptPaths, LoopbackProvider};
use nano_server_net::security::registry::{RegistryInputs, build_chain};
use nano_server_net::security::{
    AuthProvider, ConfigError, Principal, PrincipalKind, ProviderChain, RequestParts,
    WatchedFileFactory, authorizer,
};

/// Builds the authorizer: `authorizer::from_config` when enabled, else
/// [`AllowAuthenticated`] (today's behaviour).
pub fn build_authorizer(
    section: &AuthorizationsSection,
    files: &WatchedFileFactory,
) -> Result<Arc<dyn Authorizer>, ConfigError> {
    if section.enabled {
        match authorizer::from_config(section, files)? {
            Some(a) => return Ok(a),
            None => {
                return Err(ConfigError::Invalid(
                    "`security.authorizations` is enabled but produced no authorizer".into(),
                ));
            }
        }
    }
    Ok(Arc::new(AllowAuthenticated))
}

/// Inputs to [`SecurityGate::build`] that do not come from the config file.
pub struct GateInputs {
    /// Static-tokens shorthand after file > env precedence.
    pub api_token_env: Option<String>,
    /// Loopback allow lists.
    pub loopback: LoopbackProvider,
    /// Requests served without authentication (`/health`, webhook ingress,
    /// an app's agentic WebSocket upgrade).
    pub exempt: fn(&RequestParts<'_>) -> bool,
    /// The cluster secret set admitting peers on `/cluster`.
    pub cluster_secrets: Option<Arc<SharedClusterSecrets>>,
    /// The cluster secret header name.
    pub cluster_header: &'static str,
}

/// The gateway's gate: authentication chain + authorizer.
pub struct SecurityGate {
    pub chain: ProviderChain,
    pub authorizer: Arc<dyn Authorizer>,
    pub metrics_exempt: bool,
    /// The console login (#2706), when `basic` or an `oidc` issuer with
    /// `console-login` can sign a browser in. Its routes are mounted by the
    /// console listener and exempt from the chain.
    pub console_login: Option<Arc<ConsoleLogin>>,
    /// The node's engine enforcement status (#3519). Unattached = never in
    /// force, so every command keeps its gateway check (fail closed).
    pub engine_enforcement: OnceLock<Arc<crate::engine_enforcement::Status>>,
}

impl std::fmt::Debug for SecurityGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecurityGate")
            .field("chain", &self.chain)
            .field("metrics_exempt", &self.metrics_exempt)
            .finish_non_exhaustive()
    }
}

impl SecurityGate {
    /// Builds the gate from the config file through the registry and the
    /// modules' `from_config` constructors.
    pub fn build(
        file: &FileConfig,
        files: &WatchedFileFactory,
        inputs: GateInputs,
    ) -> Result<Self, ConfigError> {
        let built = build_chain(
            &file.security,
            files,
            &RegistryInputs {
                api_token_env: inputs.api_token_env,
                loopback: inputs.loopback,
            },
        )?;
        let exempt = inputs.exempt;
        let login = built.console_login.is_some();
        // A verified client certificate is a gateway credential only when the
        // `client-cert` identity provider is in the chain (#2630). With
        // transport-only mTLS the certificate authenticates nothing here, so
        // it must not suppress a self-authenticating exemption (an agentic
        // upgrade the app checks itself would otherwise become a 401).
        let cert_identity = file
            .security
            .provider_order()
            .contains(&nano_server_net::security::config::ProviderName::ClientCert);
        let mut providers: Vec<Arc<dyn AuthProvider>> = vec![Arc::new(ExemptPaths {
            exempt: Box::new(move |req: &RequestParts<'_>| {
                let mut seen = *req;
                if !cert_identity {
                    seen.client_cert = None;
                }
                exempt(&seen)
                    || (login && console_login::is_auth_path(req.path))
                    || (!login && is_login_off_config_read(req))
            }),
        })];
        if let Some(secrets) = inputs.cluster_secrets {
            providers.push(Arc::new(ClusterSecretProvider {
                header: inputs.cluster_header,
                path: nano_server_net::remote_auth::CLUSTER_PATH,
                secrets,
            }));
        }
        providers.extend(built.providers);
        Ok(Self {
            chain: ProviderChain::new(providers),
            authorizer: build_authorizer(&file.security.authorizations, files)?,
            metrics_exempt: file.security.metrics.exempt,
            console_login: built.console_login,
            engine_enforcement: OnceLock::new(),
        })
    }

    /// Attaches the node's engine enforcement status (once, at startup).
    pub fn attach_engine_enforcement(&self, status: Arc<crate::engine_enforcement::Status>) {
        let _ = self.engine_enforcement.set(status);
    }

    /// Whether the gateway leaves this command's authorization to the engine
    /// (#3519). The one decision REST and Falcon share:
    /// [`crate::engine_enforcement::engine_decides_command`]. `engine_checked`
    /// comes from `security_mapping::rest_engine_checked` /
    /// `falcon_engine_checked`.
    pub fn engine_decides_command(&self, principal: &Principal, engine_checked: bool) -> bool {
        crate::engine_enforcement::engine_decides_command(
            engine_checked,
            caller_of(principal).is_some(),
            self.engine_enforcement
                .get()
                .is_some_and(|s| s.commands_effective()),
        )
    }

    /// Fail closed: a non-loopback bind needs a provider that can admit a
    /// non-loopback caller (anything but `loopback`, the exempt paths and the
    /// cluster secret).
    pub fn check_bind(&self, listen_ip: IpAddr) -> Result<(), String> {
        if nano_server_net::remote_auth::ip_is_loopback(listen_ip) {
            return Ok(());
        }
        let remote_capable = self.chain.serves_remote();
        if remote_capable {
            Ok(())
        } else {
            Err(format!(
                "refusing to bind {listen_ip}: a non-loopback bind needs a non-loopback security provider \
                 (set {} or configure one in the security config file)",
                nano_server_net::remote_auth::API_TOKEN_ENV
            ))
        }
    }
}

/// With console login OFF, the console reads `GET /console/auth/config`
/// (answered `{"loginEnabled":false}` by the disabled router) before it holds
/// a gateway credential (#2854). Exactly that read is exempt: any other method
/// (or an unknown one, failing closed) and any other `/console/auth/` path
/// stays gated.
fn is_login_off_config_read(req: &RequestParts<'_>) -> bool {
    req.method == Some(&Method::GET) && req.path == "/console/auth/config"
}

impl SecurityGate {
    /// The one exemption predicate shared by `check` and `is_expensive`, so the
    /// admission decision cannot drift from the authentication decision.
    fn is_metrics_exempt(&self, req: &RequestParts<'_>) -> bool {
        self.metrics_exempt && req.path == "/metrics"
    }
}

impl RequestGate for SecurityGate {
    fn check(&self, method: &Method, req: &RequestParts<'_>) -> GateVerdict {
        if self.is_metrics_exempt(req) {
            return GateVerdict::Allow(Principal::builtin(
                "metrics",
                PrincipalKind::Anonymous,
                "metrics-exempt",
            ));
        }
        let principal = match authenticate_and_record(&self.chain, method, req) {
            Ok(p) => p,
            Err(e) => return GateVerdict::Unauthorized(e),
        };
        // Exempt paths (`/health`, webhook ingress) are served without a
        // credential, so there is no principal to authorize: grants never
        // apply to them, exactly like `[security.metrics] exempt`. A cluster
        // peer admitted by the cluster secret (on `/cluster` and the
        // read-only `GET` peer probes) is node-to-node admission, not a
        // client: client grants do not apply, as on the dedicated internal
        // listener. Anything else it reaches (a non-`GET` probe path) is
        // refused, so the secret never grants a write.
        let principal = match nano_server_net::security::gate::cluster_peer_verdict(
            method, req.path, principal,
        ) {
            GateVerdictOr::Decided(verdict) => return verdict,
            GateVerdictOr::Other(principal) => principal,
        };
        if principal.provider == EXEMPT_NAME {
            return GateVerdict::Allow(principal);
        }
        // Self-service routes (`x-required-permissions: []`) need no grant:
        // any authenticated caller reads who it is and its own authorizations.
        if crate::security_mapping::grant_free(method, req.path) {
            return GateVerdict::Allow(principal);
        }
        // Once engine enforcement is in force on every partition, a command
        // the engine authorizes is checked there against the engine grants,
        // not here against the file grants (#3519).
        if self.engine_decides_command(
            &principal,
            crate::security_mapping::rest_engine_checked(method, req.path),
        ) {
            return GateVerdict::Allow(principal);
        }
        let (action, resource) = crate::security_mapping::rest(method, req.path).unwrap_or((
            nano_server_net::security::authz::Action::Read,
            Resource::of(ResourceType::System),
        ));
        match self.authorizer.authorize(&principal, &action, &resource) {
            Decision::Allow => GateVerdict::Allow(principal),
            Decision::Deny => {
                tracing::info!(principal = %principal.qualified_id(), provider = %principal.provider, ?action, ?resource, "request forbidden");
                GateVerdict::Forbidden(principal)
            }
        }
    }

    fn challenges(&self) -> Vec<&'static str> {
        self.chain.challenges()
    }

    fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        // An exempt request skips the chain in `check`, so it never verifies a
        // password and must not take (or be shed for want of) a permit.
        !self.is_metrics_exempt(req) && self.chain.is_expensive(req)
    }
}

/// Requests the remote-peer bearer layer exempts (issue #2299): the liveness
/// probe, the public `/v2/status` and `/v2/license` endpoints (#2925) and
/// cluster-wide `/cluster/v2/status{,/upgrade}` (#3210), a signed
/// document link, which carries its own credential (#2905), and the
/// self-authenticating console routes (the webhook ingresses, which carry their
/// own per-trigger secret, and an app's agentic WebSocket upgrade, which the
/// app authenticates, issue #2917).
pub(crate) fn remote_auth_exempt(req: &RequestParts<'_>) -> bool {
    req.path == "/health"
        || is_public_api_path(req.path)
        || req.path.starts_with(crate::documents::LINK_PREFIX)
        || is_self_authenticating_request(req)
}

/// The v2 routes Camunda serves unauthenticated (`SecurityPaths`
/// `UNPROTECTED_API_PATHS`; the spec declares both `security: []`):
/// `GET /v2/status` (`spec/cluster.yaml`) and `GET /v2/license`
/// (`spec/licenses.yaml`). Relative to `/v2`.
const PUBLIC_API_ROUTES: &[&str] = &["/status", "/license"];

/// Whether `path` is a [`PUBLIC_API_ROUTES`] entry, served unprefixed or under
/// the default physical tenant only (`/physical-tenants/{other}/v2/...` is a
/// 404, which stays authenticated).
fn is_public_api_path(path: &str) -> bool {
    let rest = path
        .strip_prefix("/physical-tenants/default")
        .unwrap_or(path)
        .strip_prefix("/v2");
    rest.is_some_and(|r| PUBLIC_API_ROUTES.contains(&r)) || PUBLIC_CLUSTER_ROUTES.contains(&path)
}

/// The cluster-wide routes Camunda 8.10 serves unauthenticated on the bare
/// root (`spec/cluster-admin.yaml` `getClusterStatus` /
/// `getClusterUpgradeStatus`, both `security: []`; #3210). Absolute paths.
const PUBLIC_CLUSTER_ROUTES: &[&str] = &["/cluster/v2/status", "/cluster/v2/status/upgrade"];

/// Those routes exist only with the `console` feature. Gating a helper
/// (rather than a statement inside `remote_auth_exempt`) keeps both feature
/// builds a single boolean expression, which `clippy::needless_bool` (Rust
/// 1.100, #2540) otherwise flags in the default build.
#[cfg(feature = "console")]
fn is_self_authenticating_request(req: &RequestParts<'_>) -> bool {
    nano_server_console::local_operator::is_self_authenticating_request(req)
}

#[cfg(not(feature = "console"))]
fn is_self_authenticating_request(_req: &RequestParts<'_>) -> bool {
    false
}

/// `security hash --kind token|password`: hashes `secret` with the owning
/// module's `hash_secret` (`static_tokens` for tokens, `basic` for passwords).
/// `args` are the words after `security`.
#[cfg(test)]
pub fn hash_cli(args: &[String], secret: &str) -> Result<String, String> {
    hash_with(parse_hash_args(args)?, secret)
}

/// What `security hash` hashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashKind {
    Token,
    Password,
}

/// Parses the words after `security` WITHOUT touching stdin, so help and
/// invalid invocations answer immediately. `Err` carries the usage text.
pub fn parse_hash_args(args: &[String]) -> Result<HashKind, String> {
    let mut it = args.iter().map(String::as_str);
    if it.next() != Some("hash") {
        return Err(HASH_USAGE.to_string());
    }
    let mut kind = None;
    while let Some(a) = it.next() {
        match a {
            "-h" | "--help" => return Err(HASH_USAGE.to_string()),
            "--kind" => kind = it.next(),
            other => kind = other.strip_prefix("--kind=").or(kind),
        }
    }
    match kind {
        Some("token") => Ok(HashKind::Token),
        Some("password") => Ok(HashKind::Password),
        _ => Err(HASH_USAGE.to_string()),
    }
}

/// Hashes `secret` with the owning module's `hash_secret`.
pub fn hash_with(kind: HashKind, secret: &str) -> Result<String, String> {
    let result = match kind {
        HashKind::Token => nano_server_net::security::static_tokens::hash_secret(secret),
        HashKind::Password => nano_server_net::security::basic::hash_secret(secret),
    };
    result.map_err(|e| e.to_string())
}

/// True when the `security` args only ask for help.
pub fn is_help(args: &[String]) -> bool {
    args.iter().any(|a| a == "-h" || a == "--help")
}

/// Usage of the `security` subcommand.
pub const HASH_USAGE: &str =
    "usage: nanobpm security hash --kind token|password   (reads the secret from stdin)";

static INSTALLED: OnceLock<Arc<SecurityGate>> = OnceLock::new();

/// Installs the process gate (once, at startup) so per-frame Falcon checks
/// use the same authorizer as the upgrade.
pub fn install(gate: Arc<SecurityGate>) -> bool {
    INSTALLED.set(gate).is_ok()
}

static TOKEN_CLAIMS: OnceLock<nano_server_raft::caller::TokenClaimAllowList> = OnceLock::new();

/// Installs the `[security.caller-claims] token-claims` allow-list (once, at
/// startup) that [`caller_of`] filters token claims through (#2700).
pub fn install_token_claims(names: Vec<String>) -> bool {
    TOKEN_CLAIMS
        .set(nano_server_raft::caller::TokenClaimAllowList::new(names))
        .is_ok()
}

/// Whether the token claim `name` is forwarded to the engine
/// (`[security.caller-claims] token-claims`; none before installation).
/// The token claims forwarded to the engine, carried by the guarded
/// enforcement-policy command (#4091) so every replica decides alike.
pub fn forwarded_token_claims() -> Vec<String> {
    TOKEN_CLAIMS
        .get()
        .map(|a| a.names().to_vec())
        .unwrap_or_default()
}

pub fn token_claim_forwarded(name: &str) -> bool {
    TOKEN_CLAIMS.get().is_some_and(|a| a.forwards(name))
}

/// The engine caller claims of an admitted principal (#2700, ADR 0071).
pub fn caller_of(principal: &Principal) -> Option<nanobpmn_engine_core::CallerClaims> {
    let empty = nano_server_raft::caller::TokenClaimAllowList::default();
    nano_server_raft::caller::claims_of(principal, TOKEN_CLAIMS.get().unwrap_or(&empty))
}

/// REST middleware, inside the security gate: runs the rest of the request as
/// the principal the gate admitted, so every command it reaches records that
/// caller (#2700). A request without an admitted principal (no gate
/// installed) runs with no caller, exactly as before. The request is a
/// client's inbound command, so every queue in front of the engine bounds its
/// wait (#4020, `command_admission`).
pub async fn scope_rest_caller(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let caller = req.extensions().get::<Principal>().and_then(caller_of);
    nano_server_raft::caller::ingress(caller, next.run(req)).await
}

/// REST middleware for engine enforcement strict mode (#4092): while the
/// policy is not in force on this node, an ordinary client write (see
/// [`crate::engine_enforcement::is_ordinary_client_write`]) is refused `503`
/// with `Retry-After`; everything else, and every request outside strict
/// mode, passes untouched.
pub async fn strict_engine_enforcement(
    axum::extract::State(status): axum::extract::State<
        std::sync::Arc<crate::engine_enforcement::Status>,
    >,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if !status.strict() || status.effective() {
        return next.run(req).await;
    }
    let admitted = crate::security_mapping::rest(req.method(), req.uri().path())
        .is_none_or(|(action, resource)| status.admits(action, resource.kind));
    if admitted {
        return next.run(req).await;
    }
    strict_refusal_response()
}

/// The `503` problem a strict-mode refusal answers (#4092).
pub fn strict_refusal_response() -> axum::response::Response {
    use axum::response::IntoResponse;
    let body = serde_json::json!({
        "type": "about:blank",
        "title": "Service Unavailable",
        "status": 503,
        "detail": crate::engine_enforcement::STRICT_REFUSAL,
    });
    (
        http::StatusCode::SERVICE_UNAVAILABLE,
        [
            (http::header::CONTENT_TYPE, "application/problem+json"),
            (http::header::RETRY_AFTER, "5"),
        ],
        body.to_string(),
    )
        .into_response()
}

/// Authorizes one Falcon frame for the session's principal. With no installed
/// gate (unit tests, embedded routers) every frame of an admitted session is
/// allowed, as before.
pub fn authorize_frame(principal: &Principal, frame: &ClientFrame) -> bool {
    let Some(gate) = INSTALLED.get() else {
        return true;
    };
    gate.authorize_frame(principal, frame)
}

/// The revocable session behind a Falcon upgrade (#2706): the session
/// `login_redirect` captured before the gate ran, when its user is the
/// admitted `principal`, so the socket ends when that session is logged out
/// or expires. `None` for a principal admitted by any other credential.
///
/// It never re-looks the session up: a logout racing the upgrade leaves the
/// captured (now dead) handle in place, so the socket closes at its first
/// re-check instead of running unrevocable.
pub fn session_handle(
    principal: Option<&Principal>,
    captured: Option<nano_server_net::security::session::SessionHandle>,
) -> Option<nano_server_net::security::session::SessionHandle> {
    let principal = principal?;
    captured.filter(|h| h.principal() == principal)
}

impl SecurityGate {
    /// Authorizes one Falcon frame against this gate's authorizer (the
    /// per-frame check [`authorize_frame`] runs for every admitted session).
    pub fn authorize_frame(&self, principal: &Principal, frame: &ClientFrame) -> bool {
        if self.engine_decides_command(
            principal,
            crate::security_mapping::falcon_engine_checked(frame),
        ) {
            return true;
        }
        let (action, resource) = crate::security_mapping::falcon(frame);
        match self.authorizer.authorize(principal, &action, &resource) {
            Decision::Allow => true,
            Decision::Deny => {
                tracing::info!(principal = %principal.qualified_id(), provider = %principal.provider, ?action, ?resource, "falcon frame forbidden");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #2706: a logout racing a Falcon upgrade (after the gate admitted it,
    /// before the handler) must not leave the socket unrevocable. The handle
    /// was captured before the gate, so the handler still gets it, already
    /// dead; a principal admitted by another credential gets none.
    #[test]
    fn falcon_keeps_the_captured_session_through_a_racing_logout() {
        use nano_server_net::security::session::{SessionHandle, SessionStore};
        let store = std::sync::Arc::new(SessionStore::new(std::time::Duration::from_secs(600)));
        let alice = Principal::new("alice", PrincipalKind::User, "basic");
        let n = store.create(alice.clone(), None).unwrap();
        let captured = SessionHandle::capture(store.clone(), &n.id).unwrap();
        store.remove(&n.id);
        let h = session_handle(Some(&alice), Some(captured.clone()))
            .expect("the captured handle survives the logout");
        assert!(!h.is_live(), "and reports the session ended");
        let bob = Principal::new("bob", PrincipalKind::User, "basic");
        assert!(session_handle(Some(&bob), Some(captured.clone())).is_none());
        assert!(session_handle(None, Some(captured)).is_none());
        assert!(session_handle(Some(&alice), None).is_none());
    }

    /// #2700: the REST middleware runs the request as the principal the gate
    /// admitted (inserted as a request extension), so the handler — and every
    /// command funnel it reaches — sees that caller; a request with no
    /// admitted principal runs with none.
    #[tokio::test]
    async fn rest_requests_run_as_the_admitted_caller() {
        use tower::ServiceExt;
        let app = || {
            axum::Router::new()
                .route(
                    "/who",
                    axum::routing::get(|| async {
                        format!("{:?}", nano_server_raft::caller::current())
                    }),
                )
                .layer(axum::middleware::from_fn(scope_rest_caller))
        };
        let body = |resp: axum::response::Response| async move {
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 16)
                .await
                .unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        };
        let mut req = axum::extract::Request::get("/who")
            .body(axum::body::Body::empty())
            .unwrap();
        req.extensions_mut().insert(
            Principal::new(
                "alice",
                nano_server_net::security::PrincipalKind::User,
                "basic",
            )
            .with_namespace("basic"),
        );
        let seen = body(app().oneshot(req).await.unwrap()).await;
        let expected = format!(
            "{:?}",
            Some(nanobpmn_engine_core::CallerClaims::user("alice"))
        );
        assert_eq!(seen, expected);
        let req = axum::extract::Request::get("/who")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(body(app().oneshot(req).await.unwrap()).await, "None");
    }

    /// #2854 review: with console login OFF the console still reads
    /// `GET /console/auth/config` (answered `{"loginEnabled":false}`) before
    /// it holds any gateway credential. The gate must admit exactly that
    /// request without one, or the app view reads a `401` as an outage and
    /// retries forever. Every other `/console/auth/` path and method stays
    /// gated.
    #[test]
    fn login_off_admits_only_the_auth_config_read_without_a_credential() {
        use axum::http::HeaderMap;
        let headers = HeaderMap::new();
        let remote: IpAddr = [203, 0, 113, 7].into();
        let gate = SecurityGate::build(
            &parse("[security]\nproviders = [\"static-tokens\"]\n"),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap();
        let verdict = |method: &Method, path: &str| {
            let req = RequestParts::new(&headers, Some(remote), path, None).with_method(method);
            gate.check(method, &req)
        };
        assert!(matches!(
            verdict(&Method::GET, "/console/auth/config"),
            GateVerdict::Allow(_)
        ));
        for (m, p) in [
            (Method::POST, "/console/auth/config"),
            (Method::HEAD, "/console/auth/config"),
            (Method::GET, "/console/auth/config/x"),
            (Method::GET, "/console/auth/session"),
            (Method::POST, "/console/auth/logout"),
            (Method::GET, "/console/api/x"),
        ] {
            assert!(
                matches!(verdict(&m, p), GateVerdict::Unauthorized(_)),
                "{m} {p} must stay gated"
            );
        }
        // A request with no known method fails closed.
        let req = RequestParts::new(&headers, Some(remote), "/console/auth/config", None);
        assert!(matches!(
            gate.check(&Method::GET, &req),
            GateVerdict::Unauthorized(_)
        ));
    }

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";

    fn inputs(token: Option<&str>) -> GateInputs {
        GateInputs {
            api_token_env: token.map(str::to_string),
            loopback: LoopbackProvider::default(),
            exempt: remote_auth_exempt,
            cluster_secrets: None,
            cluster_header: "x-nano-cluster-secret",
        }
    }

    fn parse(s: &str) -> FileConfig {
        crate::config_file::parse(s).unwrap()
    }

    fn grants_gate(grants: &str) -> SecurityGate {
        let cfg = format!("[security.authorizations]\nenabled = true\n{grants}");
        SecurityGate::build(
            &parse(&cfg),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap()
    }

    const SYSTEM_READ: &str = "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"SYSTEM\"\nresource-ids = [\"*\"]\npermissions = [\"READ\"]\n";
    const JOB_WORK: &str = "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"JOB\"\nresource-ids = [\"*\"]\npermissions = [\"WORK\"]\n";

    /// #2630 review: with transport-only mTLS (`client-cert` not in
    /// `security.providers`) a presented certificate is no gateway credential,
    /// so an app's agentic upgrade stays exempt (the SECURE-mode app checks its
    /// own token) instead of a 401. With the `client-cert` provider enabled the
    /// certificate is verified by the chain instead (pinned by
    /// `local_operator::tests::certificate_only_agentic_upgrade_is_not_exempt`).
    #[cfg(feature = "console")]
    #[test]
    fn transport_only_mtls_keeps_agentic_upgrade_exempt() {
        use axum::http::{HeaderMap, header};
        let mut headers = HeaderMap::new();
        headers.insert(header::UPGRADE, "websocket".parse().unwrap());
        headers.insert(header::CONNECTION, "Upgrade".parse().unwrap());
        let remote: IpAddr = [203, 0, 113, 7].into();
        let der = [0u8; 4];
        let path = "/console/app-view/acme/agentic";
        let gate = SecurityGate::build(
            &parse("[security]\nproviders = [\"static-tokens\"]\n"),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap();
        let req = RequestParts::new(&headers, Some(remote), path, None)
            .with_method(&Method::GET)
            .with_client_cert(&der);
        assert!(matches!(
            gate.check(&Method::GET, &req),
            GateVerdict::Allow(_)
        ));
    }

    #[test]
    fn public_status_and_license_are_neither_authenticated_nor_authorized() {
        // #2925 review: `/v2/status` is declared public (`security: []`); with
        // grants enabled, a remote caller without a credential (and without a
        // System read grant) must still be served, not 401/403.
        use axum::http::HeaderMap;
        let headers = HeaderMap::new();
        let remote: IpAddr = [203, 0, 113, 7].into();
        for grants in ["", SYSTEM_READ, JOB_WORK] {
            let gate = grants_gate(grants);
            for path in [
                "/v2/status",
                "/physical-tenants/default/v2/status",
                "/v2/license",
                "/physical-tenants/default/v2/license",
                "/cluster/v2/status",
                "/cluster/v2/status/upgrade",
            ] {
                let req = RequestParts::new(&headers, Some(remote), path, None);
                assert!(
                    matches!(gate.check(&Method::GET, &req), GateVerdict::Allow(_)),
                    "{path} grants {grants:?}"
                );
            }
            // Other tenants and lookalike paths stay authenticated.
            for path in [
                "/physical-tenants/other/v2/status",
                "/v2/status/x",
                "/v2/statusx",
                "/physical-tenants/other/v2/license",
                "/v2/license/x",
                "/license",
                "/physical-tenants/default/license",
                "/cluster/v2/status/x",
                "/cluster/v2/topology",
                "/physical-tenants/default/cluster/v2/status",
                "/v2/cluster/v2/status",
            ] {
                let req = RequestParts::new(&headers, Some(remote), path, None);
                assert!(
                    matches!(gate.check(&Method::GET, &req), GateVerdict::Unauthorized(_)),
                    "{path} grants {grants:?}"
                );
            }
        }
    }

    #[test]
    fn exempt_health_is_not_authorized_against_grants() {
        // Regression: with grants enabled and no anonymous grant, `/health`
        // must stay reachable without a credential (readiness probes).
        use axum::http::HeaderMap;
        let headers = HeaderMap::new();
        let remote: IpAddr = [203, 0, 113, 7].into();
        for grants in ["", SYSTEM_READ] {
            let gate = grants_gate(grants);
            let req = RequestParts::new(&headers, Some(remote), "/health", None);
            assert!(
                matches!(gate.check(&Method::GET, &req), GateVerdict::Allow(_)),
                "grants {grants:?}"
            );
            // A non-exempt path is still authorized (no credential => 401).
            let req = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
            assert!(matches!(
                gate.check(&Method::GET, &req),
                GateVerdict::Unauthorized(_)
            ));
        }
    }

    #[test]
    fn cluster_secret_peer_is_not_authorized_against_client_grants() {
        // Regression: on the public listener `/cluster` admits peers by the
        // cluster secret; client grants must not 403 the peer upgrade.
        use axum::http::{HeaderMap, HeaderValue};
        use nano_server_net::secret::{ClusterSecretSet, SharedClusterSecrets};
        let secret = "peer-secret-0123456789abcdef0123";
        let remote: IpAddr = [203, 0, 113, 7].into();
        for grants in ["", SYSTEM_READ, JOB_WORK] {
            let cfg = format!("[security.authorizations]\nenabled = true\n{grants}");
            let mut inp = inputs(Some(TOKEN));
            inp.cluster_secrets = Some(Arc::new(SharedClusterSecrets::new(
                ClusterSecretSet::single(secret),
            )));
            let gate =
                SecurityGate::build(&parse(&cfg), &WatchedFileFactory::default(), inp).unwrap();
            let mut headers = HeaderMap::new();
            headers.insert("x-nano-cluster-secret", HeaderValue::from_static(secret));
            let req = RequestParts::new(&headers, Some(remote), "/cluster", None);
            assert!(
                matches!(gate.check(&Method::GET, &req), GateVerdict::Allow(_)),
                "grants {grants:?}"
            );
            // The secret admits the read-only peer probes (GET only) ...
            for probe in nano_server_net::secret::PEER_PROBE_PATHS {
                let req = RequestParts::new(&headers, Some(remote), probe, None);
                assert!(
                    matches!(gate.check(&Method::GET, &req), GateVerdict::Allow(_)),
                    "GET {probe} grants {grants:?}"
                );
                assert!(
                    matches!(gate.check(&Method::POST, &req), GateVerdict::Forbidden(_)),
                    "POST {probe} grants {grants:?}"
                );
            }
            // ... and nothing else.
            for other in [
                "/v2/process-instances",
                "/console/api/metrics",
                "/v2/jobs/activation",
            ] {
                let req = RequestParts::new(&headers, Some(remote), other, None);
                assert!(
                    matches!(gate.check(&Method::GET, &req), GateVerdict::Unauthorized(_)),
                    "{other}"
                );
            }
        }
    }

    /// #2702 review: the self-service identity routes need authentication
    /// but no grant; their neighbours stay grant-checked.
    #[test]
    fn self_service_routes_need_no_grant() {
        use axum::http::{HeaderMap, HeaderValue, header};
        let remote: IpAddr = [203, 0, 113, 7].into();
        let gate = grants_gate(JOB_WORK);
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
        );
        let at = |headers: &HeaderMap, method: &Method, path: &str| {
            gate.check(
                method,
                &RequestParts::new(headers, Some(remote), path, None),
            )
        };
        for (method, path) in [
            (Method::GET, "/v2/authentication/me"),
            (Method::POST, "/v2/authentication/me/authorizations/search"),
        ] {
            assert!(
                matches!(at(&headers, &method, path), GateVerdict::Allow(_)),
                "{method} {path}"
            );
            assert!(
                matches!(
                    at(&HeaderMap::new(), &method, path),
                    GateVerdict::Unauthorized(_)
                ),
                "{method} {path} without a credential"
            );
        }
        for (method, path) in [
            (Method::GET, "/v2/users/alice"),
            (Method::POST, "/v2/users/search"),
            (Method::POST, "/v2/authorizations/search"),
        ] {
            assert!(
                matches!(at(&headers, &method, path), GateVerdict::Forbidden(_)),
                "{method} {path}"
            );
        }
    }

    #[test]
    fn frame_and_rest_job_activation_share_grant_decisions() {
        use axum::http::{HeaderMap, HeaderValue, header};
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
        );
        let remote: IpAddr = [203, 0, 113, 7].into();
        let frame = ClientFrame::ActivateJobs {
            corr: 1,
            job_type: "t".into(),
            with_lease: false,
            worker: "w".into(),
            max_jobs: 1,
            timeout: None,
            fetch_variable: None,
        };
        for (grants, allowed) in [
            (SYSTEM_READ.to_string(), false),
            (format!("{SYSTEM_READ}{JOB_WORK}"), true),
        ] {
            let gate = grants_gate(&grants);
            // The upgrade (SYSTEM/READ) is admitted either way.
            let up = RequestParts::new(&headers, Some(remote), "/falcon", None);
            let GateVerdict::Allow(principal) = gate.check(&Method::GET, &up) else {
                panic!("upgrade must be admitted");
            };
            assert_eq!(gate.authorize_frame(&principal, &frame), allowed);
            let rest = RequestParts::new(&headers, Some(remote), "/v2/jobs/activation", None);
            let verdict = gate.check(&Method::POST, &rest);
            assert_eq!(
                matches!(verdict, GateVerdict::Allow(_)),
                allowed,
                "{verdict:?}"
            );
            if !allowed {
                assert!(matches!(verdict, GateVerdict::Forbidden(_)));
            }
        }
    }

    #[test]
    fn hash_cli_dispatches_by_kind() {
        let a = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // Each kind reaches its own module (both stubs today, naming themselves).
        let token = hash_cli(&a(&["hash", "--kind", "token"]), "s").unwrap_err();
        assert_eq!(
            token,
            nano_server_net::security::static_tokens::hash_secret("s")
                .unwrap_err()
                .to_string()
        );
        // `basic` is implemented (phase 4): a salted argon2id hash.
        let pw = hash_cli(&a(&["hash", "--kind=password"]), "s").unwrap();
        assert!(pw.starts_with("$argon2id$"), "{pw}");
        assert_eq!(hash_cli(&a(&["hash"]), "s").unwrap_err(), HASH_USAGE);
        assert_eq!(
            hash_cli(&a(&["hash", "--kind", "bogus"]), "s").unwrap_err(),
            HASH_USAGE
        );
        assert_eq!(hash_cli(&a(&["nope"]), "s").unwrap_err(), HASH_USAGE);
    }

    #[test]
    fn hash_args_parse_without_a_secret() {
        // Parsing never needs the secret, so main validates before stdin.
        let a = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            parse_hash_args(&a(&["hash", "--kind", "token"])),
            Ok(HashKind::Token)
        );
        assert_eq!(
            parse_hash_args(&a(&["hash", "--kind=password"])),
            Ok(HashKind::Password)
        );
        for bad in [
            &["hash", "--kind", "bogus"][..],
            &["--help"],
            &["hash", "--help"],
            &[],
        ] {
            assert_eq!(parse_hash_args(&a(bad)).unwrap_err(), HASH_USAGE, "{bad:?}");
        }
        assert!(is_help(&a(&["--help"])) && is_help(&a(&["hash", "-h"])));
        assert!(!is_help(&a(&["hash", "--kind", "token"])));
    }

    #[test]
    fn explicit_none_admits_remote_and_its_absence_refuses() {
        use axum::http::HeaderMap;
        let files = WatchedFileFactory::default();
        let public: IpAddr = [0, 0, 0, 0].into();
        let remote: IpAddr = [203, 0, 113, 7].into();
        let headers = HeaderMap::new();
        let open = SecurityGate::build(
            &parse("[security]\nproviders = [\"none\"]"),
            &files,
            inputs(None),
        )
        .unwrap();
        assert!(open.check_bind(public).is_ok());
        for path in ["/v2/topology", "/falcon"] {
            let req = RequestParts::new(&headers, Some(remote), path, None);
            match open.check(&Method::GET, &req) {
                GateVerdict::Allow(p) => assert_eq!(p.kind, PrincipalKind::Anonymous, "{path}"),
                other => panic!("{path}: {other:?}"),
            }
        }
        // Same bind without the explicit opt-in: refused.
        let closed = SecurityGate::build(&FileConfig::default(), &files, inputs(None)).unwrap();
        assert!(closed.check_bind(public).is_err());
        let req = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
        assert!(matches!(
            closed.check(&Method::GET, &req),
            GateVerdict::Unauthorized(_)
        ));
    }

    #[test]
    fn empty_bearer_never_falls_through_to_none() {
        use axum::http::HeaderMap;
        let g = SecurityGate::build(
            &parse("[security]\nproviders = [\"static-tokens\", \"none\"]"),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap();
        let remote: IpAddr = [203, 0, 113, 7].into();
        let cases: [&[u8]; 6] = [
            b"Bearer",
            b"Bearer   ",
            b"Bearer wrong",
            b"Bearer\twrong",
            b"Bearer\t",
            b"Bearer \xffwrong",
        ];
        for h in cases {
            let mut headers = HeaderMap::new();
            headers.insert(
                "authorization",
                axum::http::HeaderValue::from_bytes(h).unwrap(),
            );
            let req = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
            assert!(
                matches!(g.check(&Method::GET, &req), GateVerdict::Unauthorized(_)),
                "{h:?}"
            );
        }
    }

    #[test]
    fn default_config_is_today_chain() {
        let g = SecurityGate::build(
            &FileConfig::default(),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap();
        assert_eq!(g.chain.names(), vec!["exempt", "loopback", "static-tokens"]);
        assert!(!g.metrics_exempt);
    }

    #[test]
    fn fail_closed_without_remote_provider() {
        let files = WatchedFileFactory::default();
        let g = SecurityGate::build(&FileConfig::default(), &files, inputs(None)).unwrap();
        let public: IpAddr = [0, 0, 0, 0].into();
        assert!(g.check_bind([127, 0, 0, 1].into()).is_ok());
        assert!(g.check_bind(public).is_err());
        let g = SecurityGate::build(&FileConfig::default(), &files, inputs(Some(TOKEN))).unwrap();
        assert!(g.check_bind(public).is_ok());
    }

    #[test]
    fn metrics_exemption_is_configurable() {
        let files = WatchedFileFactory::default();
        let g = SecurityGate::build(
            &parse("[security.metrics]\nexempt = true\n"),
            &files,
            inputs(Some(TOKEN)),
        )
        .unwrap();
        let headers = axum::http::HeaderMap::new();
        let remote: IpAddr = [10, 0, 0, 1].into();
        let req = RequestParts::new(&headers, Some(remote), "/metrics", None);
        assert!(matches!(g.check(&Method::GET, &req), GateVerdict::Allow(_)));
        let g = SecurityGate::build(&FileConfig::default(), &files, inputs(Some(TOKEN))).unwrap();
        assert!(matches!(
            g.check(&Method::GET, &req),
            GateVerdict::Unauthorized(_)
        ));
    }

    /// An exempt `/metrics` request never reaches the chain, so it must not
    /// take a password-verification permit either: a Basic header on it would
    /// otherwise be shed with `503` while verification slots are exhausted.
    #[test]
    fn exempt_metrics_is_never_expensive() {
        let dir = tempfile::tempdir().unwrap();
        let users = dir.path().join("users.toml");
        std::fs::write(&users, "").unwrap();
        let toml = format!(
            "[security]\nproviders = [\"loopback\", \"basic\"]\n\n[security.basic]\nfile = {:?}\n\n[security.metrics]\nexempt = {{}}\n",
            users.display().to_string()
        );
        let files = WatchedFileFactory::default();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            "Basic YWxpY2U6cHc=".parse().unwrap(),
        );
        let remote: IpAddr = [10, 0, 0, 1].into();
        let metrics = RequestParts::new(&headers, Some(remote), "/metrics", None);
        let other = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
        let exempt =
            SecurityGate::build(&parse(&toml.replace("{}", "true")), &files, inputs(None)).unwrap();
        assert!(!exempt.is_expensive(&metrics));
        assert!(exempt.is_expensive(&other));
        let gated = SecurityGate::build(&parse(&toml.replace("{}", "false")), &files, inputs(None))
            .unwrap();
        assert!(gated.is_expensive(&metrics));
    }

    #[test]
    fn token_admits_remote_and_wrong_token_is_rejected() {
        let g = SecurityGate::build(
            &FileConfig::default(),
            &WatchedFileFactory::default(),
            inputs(Some(TOKEN)),
        )
        .unwrap();
        let remote: IpAddr = [10, 0, 0, 1].into();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            format!("Bearer {TOKEN}").parse().unwrap(),
        );
        let req = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
        assert!(matches!(g.check(&Method::GET, &req), GateVerdict::Allow(p) if p.id == "default"));
        headers.insert(
            axum::http::header::AUTHORIZATION,
            "Bearer wrong".parse().unwrap(),
        );
        let req = RequestParts::new(&headers, Some(remote), "/v2/topology", None);
        assert!(matches!(
            g.check(&Method::GET, &req),
            GateVerdict::Unauthorized(_)
        ));
    }
}
