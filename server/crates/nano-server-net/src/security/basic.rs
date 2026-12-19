//! The `basic` provider: `Authorization: Basic` users from a hot-reloaded file
//! (`[security.basic] file`). Phase 4 of epic #2533.
//!
//! The users file is TOML, a list of `[[user]]` tables:
//!
//! ```text
//! [[user]]
//! username = "alice"
//! hash = "$argon2id$v=19$m=19456,t=2,p=1$...$..."   # `nanobpm security hash --kind password`
//! groups = ["ops"]
//! tenants = ["tenant-a"]
//! ```
//!
//! Only argon2id PHC hashes are accepted; plaintext passwords are never
//! stored. The file is loaded through [`WatchedFileFactory`], so edits (a
//! password change, a removed user) apply within the poll period without a
//! restart, and a malformed edit keeps the last good user list.
//!
//! Decisions: a non-Basic (or absent) `Authorization` header abstains
//! (`None`); a malformed Basic header is `Malformed`; an unknown user and a
//! wrong password are both `InvalidCredential`, and both run one argon2
//! verification (a dummy hash stands in for an unknown user), so the two
//! cannot be told apart by timing. Neither the password, the hash nor the
//! header is ever logged.

use std::collections::BTreeSet;
use std::sync::Arc;

use argon2::password_hash::rand_core::OsRng;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::{ARGON2ID_IDENT, Argon2};
use serde::Deserialize;

use super::config::BasicSection;
use super::{
    AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, PrincipalKind,
    RequestParts, WatchedFile, WatchedFileFactory,
};

pub const NAME: &str = "basic";

/// The `WWW-Authenticate` challenge advertised when Basic is enabled.
pub const CHALLENGE: &str = "Basic realm=\"nano\", charset=\"UTF-8\"";

/// One `[[user]]` entry of the users file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserRecord {
    pub username: String,
    /// argon2id PHC string.
    pub hash: String,
    #[serde(default)]
    pub groups: Vec<String>,
    #[serde(default)]
    pub tenants: Vec<String>,
}

/// The parsed users file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsersFile {
    #[serde(default)]
    pub user: Vec<UserRecord>,
}

impl UsersFile {
    /// Parses and validates a users file. Errors name the offending entry by
    /// index only, never by its contents.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let text = std::str::from_utf8(bytes).map_err(|_| "not UTF-8".to_string())?;
        let file: Self = toml::from_str(text).map_err(|_| "not a valid users file".to_string())?;
        let mut seen = BTreeSet::new();
        for (i, u) in file.user.iter().enumerate() {
            if u.username.is_empty() || u.username.contains(':') {
                return Err(format!("user #{i}: username must be non-empty without ':'"));
            }
            if !seen.insert(u.username.as_str()) {
                return Err(format!("user #{i}: duplicate username"));
            }
            if !is_complete_argon2id(&u.hash) {
                return Err(format!(
                    "user #{i}: hash is not a complete argon2id PHC string"
                ));
            }
        }
        Ok(file)
    }

    fn lookup(&self, username: &str) -> Option<&UserRecord> {
        self.user.iter().find(|u| u.username == username)
    }
}

/// Where users come from. The file-backed store is the production one; the
/// trait keeps the provider independent of the source.
pub trait UserStore: Send + Sync + std::fmt::Debug {
    /// The user named `username`, if any.
    fn find(&self, username: &str) -> Option<UserRecord>;
}

impl UserStore for UsersFile {
    fn find(&self, username: &str) -> Option<UserRecord> {
        self.lookup(username).cloned()
    }
}

/// A [`UserStore`] over a hot-reloaded users file.
#[derive(Debug, Clone)]
pub struct FileUserStore {
    file: WatchedFile<UsersFile>,
}

impl UserStore for FileUserStore {
    fn find(&self, username: &str) -> Option<UserRecord> {
        self.file.snapshot().lookup(username).cloned()
    }
}

/// Authenticates `Authorization: Basic` credentials against a [`UserStore`].
#[derive(Debug)]
pub struct BasicProvider {
    store: Arc<dyn UserStore>,
    /// Verified against when the user is unknown, so unknown-user and
    /// wrong-password take the same time.
    dummy_hash: String,
    /// The password verifier (always [`verify`] in production; a test spy
    /// counts invocations deterministically instead of timing them).
    verifier: fn(&str, &[u8]) -> bool,
    /// Browser origins the operator allowed cross-origin
    /// (`NANOBPM_CORS_ORIGINS`; `*` = any), the same list the loopback
    /// provider honours. A Basic request from such an origin is admitted.
    allowed_origins: Vec<String>,
}

/// Fixed salt for the dummy hash. It protects nothing (no real password is
/// hashed with it); it only has to yield a hash with the default parameters.
const DUMMY_SALT: &str = "bmFub2JwbS1iYXNpYy1kdW1teQ";

impl BasicProvider {
    pub fn new(store: Arc<dyn UserStore>) -> Result<Self, ConfigError> {
        let err = || ConfigError::Invalid("basic: cannot build the dummy hash".into());
        let salt = SaltString::from_b64(DUMMY_SALT).map_err(|_| err())?;
        let dummy_hash = Argon2::default()
            .hash_password(b"nanobpm-basic-dummy-password", &salt)
            .map_err(|_| err())?
            .to_string();
        Ok(Self {
            store,
            dummy_hash,
            verifier: verify,
            allowed_origins: Vec::new(),
        })
    }

    /// Admits Basic-authenticated requests from these operator-allowed
    /// cross-origin browser origins (`NANOBPM_CORS_ORIGINS`).
    #[must_use]
    pub fn with_allowed_origins(mut self, allowed_origins: Vec<String>) -> Self {
        self.allowed_origins = allowed_origins;
        self
    }

    fn reject(reason: AuthFailureReason) -> Option<Result<Principal, AuthError>> {
        Some(Err(AuthError::new(NAME, reason)))
    }
}

/// `true` when `hash` is a complete, verifiable argon2id PHC string: the
/// argon2id identifier, version 0x13, valid parameters, a salt and an output.
/// Generic PHC syntax alone (e.g. a bare `$argon2id`) is not enough.
pub fn is_complete_argon2id(hash: &str) -> bool {
    let Ok(h) = PasswordHash::new(hash) else {
        return false;
    };
    h.algorithm == ARGON2ID_IDENT
        && h.version == Some(0x13)
        && h.salt.is_some_and(salt_long_enough)
        && h.hash.is_some()
        && argon2::Params::try_from(&h).is_ok()
}

/// `true` when `salt` decodes to at least Argon2's minimum salt length
/// (8 bytes). PHC syntax accepts shorter salts that Argon2 then refuses to
/// verify, which would lock the user out after a reload.
fn salt_long_enough(salt: argon2::password_hash::Salt<'_>) -> bool {
    let mut buf = [0u8; argon2::password_hash::Salt::MAX_LENGTH];
    salt.decode_b64(&mut buf)
        .is_ok_and(|b| b.len() >= argon2::MIN_SALT_LEN)
}

/// `true` when the raw header bytes name the Basic scheme, using the same
/// scheme/whitespace rules as [`parse_basic`].
fn claims_basic(raw: &[u8]) -> bool {
    let trimmed = raw.trim_ascii_start();
    let end = trimmed
        .iter()
        .position(u8::is_ascii_whitespace)
        .unwrap_or(trimmed.len());
    trimmed
        .get(..end)
        .is_some_and(|s| s.eq_ignore_ascii_case(b"basic"))
}

/// `true` when `password` matches the PHC `hash`. An unparsable hash is a
/// mismatch.
fn verify(hash: &str, password: &[u8]) -> bool {
    match PasswordHash::new(hash) {
        Ok(h) => Argon2::default().verify_password(password, &h).is_ok(),
        Err(_) => false,
    }
}

/// Decoded Basic credentials: (username, password bytes).
type Credentials = (String, Vec<u8>);

/// The payload of a `Basic` header: `None` = another scheme (abstain);
/// `Some(None)` = Basic but malformed; `Some(Some(credentials))`.
fn parse_basic(value: &str) -> Option<Option<Credentials>> {
    let value = value.trim();
    let (scheme, rest) = value
        .split_once(|c: char| c.is_ascii_whitespace())
        .unwrap_or((value, ""));
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let Some(decoded) = decode_base64(rest.trim().as_bytes()) else {
        return Some(None);
    };
    let Some(colon) = decoded.iter().position(|&b| b == b':') else {
        return Some(None);
    };
    let (user, password) = decoded.split_at(colon);
    let Ok(user) = String::from_utf8(user.to_vec()) else {
        return Some(None);
    };
    if user.is_empty() {
        return Some(None);
    }
    Some(Some((user, password.get(1..).unwrap_or_default().to_vec())))
}

/// Standard base64 (RFC 4648 §4), padding optional.
fn decode_base64(input: &[u8]) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some(u32::from(c - b'A')),
            b'a'..=b'z' => Some(u32::from(c - b'a') + 26),
            b'0'..=b'9' => Some(u32::from(c - b'0') + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let mut body = input;
    while let [rest @ .., b'='] = body {
        body = rest;
    }
    let padding = input.len() - body.len();
    if padding > 2 || (padding > 0 && !input.len().is_multiple_of(4)) || body.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(body.len() / 4 * 3 + 2);
    for chunk in body.chunks(4) {
        let mut acc: u32 = 0;
        for &c in chunk {
            acc = (acc << 6) | val(c)?;
        }
        let [_, b1, b2, b3] = acc.to_be_bytes();
        match chunk.len() {
            4 => out.extend_from_slice(&[b1, b2, b3]),
            3 => {
                let [_, _, c1, c2] = (acc >> 2).to_be_bytes();
                out.extend_from_slice(&[c1, c2]);
            }
            2 => {
                let [_, _, _, c1] = (acc >> 4).to_be_bytes();
                out.push(c1);
            }
            _ => return None,
        }
    }
    Some(out)
}

impl AuthProvider for BasicProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn challenge(&self) -> Option<&'static str> {
        Some(CHALLENGE)
    }

    fn is_expensive(&self, req: &RequestParts<'_>) -> bool {
        req.headers
            .get(axum::http::header::AUTHORIZATION)
            .is_some_and(|h| claims_basic(h.as_bytes()))
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let header = req.headers.get(axum::http::header::AUTHORIZATION)?;
        let Ok(value) = header.to_str() else {
            // Unreadable header: ours only if it claims the Basic scheme.
            return claims_basic(header.as_bytes())
                .then(|| Err(AuthError::new(NAME, AuthFailureReason::Malformed)));
        };
        let Some((username, password)) = parse_basic(value)? else {
            return Self::reject(AuthFailureReason::Malformed);
        };
        if !browser_origin_permitted(req, &self.allowed_origins) {
            return Self::reject(AuthFailureReason::InvalidCredential);
        }
        Some(self.verify_credentials(&username, &password))
    }
}

impl BasicProvider {
    /// Checks a username and password (the Basic header's, or the console
    /// login form's, #2706): always exactly one argon2 verification, known
    /// user or not. Blocking (argon2).
    pub fn verify_credentials(
        &self,
        username: &str,
        password: &[u8],
    ) -> Result<Principal, AuthError> {
        let user = self.store.find(username);
        let hash = user.as_ref().map_or(self.dummy_hash.as_str(), |u| &u.hash);
        let ok = (self.verifier)(hash, password);
        match user {
            Some(u) if ok => {
                let mut p = Principal::new(u.username, PrincipalKind::User, NAME);
                p.groups = u.groups;
                p.tenants = u.tenants;
                Ok(p)
            }
            _ => Err(AuthError::new(NAME, AuthFailureReason::InvalidCredential)),
        }
    }

    /// The operator-allowed cross-origin browser origins.
    pub fn allowed_origins(&self) -> &[String] {
        &self.allowed_origins
    }
}

/// Whether a Basic-authenticated request may proceed given its browser
/// provenance headers.
///
/// Browsers attach cached Basic credentials to cross-origin requests: a
/// WebSocket upgrade (CORS does not protect WebSockets) and a "simple"
/// cross-origin form POST (no preflight) would both run as the logged-in
/// user. So every Basic-authenticated request — REST or upgrade — that
/// carries browser provenance must be same-origin:
///
/// - `Sec-Fetch-Site` (sent by all current browsers) must be `same-origin`
///   or `none`; `same-site` is refused, which also covers an `http://` page
///   on the same host as an `https://` gateway (schemeful same-site).
/// - `Origin`, when present, must be an `http`/`https` origin whose
///   authority equals the request's `Host` (or `:authority`), and whose scheme
///   matches `X-Forwarded-Proto` when a TLS-terminating proxy sets it.
///
/// An `Origin` in the operator's CORS allow-list (`allowed_origins`,
/// `NANOBPM_CORS_ORIGINS`) is admitted whatever its `Sec-Fetch-Site`: the
/// operator explicitly trusts that browser app. A wildcard `*` entry is NOT
/// such a trust grant and never bypasses the provenance checks.
///
/// Native clients send neither header and are unaffected; anything
/// unreadable fails closed.
pub(crate) fn browser_origin_permitted(req: &RequestParts<'_>, allowed_origins: &[String]) -> bool {
    use axum::http::header;
    if let Some(origin) = req.headers.get(header::ORIGIN) {
        let Ok(origin) = origin.to_str() else {
            return false;
        };
        let origin = origin.trim().trim_end_matches('/');
        // Only an EXPLICITLY listed origin is trusted here: a wildcard `*`
        // (permissive CORS) names no app, and CORS does not protect
        // WebSockets or simple POSTs, so it must not bypass provenance.
        if crate::remote_auth::origin_is_allow_listed(allowed_origins, origin) {
            return true;
        }
    }
    if let Some(site) = req.headers.get("sec-fetch-site") {
        let Ok(site) = site.to_str() else {
            return false;
        };
        let site = site.trim();
        if !(site.eq_ignore_ascii_case("same-origin") || site.eq_ignore_ascii_case("none")) {
            return false;
        }
    }
    let Some(origin) = req.headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    same_origin_as_request(req, origin)
}

/// Whether the serialized `origin` (`scheme://authority`) is the request's
/// own origin: an `http`/`https` scheme agreeing with `X-Forwarded-Proto`
/// when a proxy set it, and an authority equal to `Host` (or the URI
/// authority). The one comparison shared by the `Origin` check above and the
/// session provider's `Referer` fallback (#2854).
pub(crate) fn same_origin_as_request(req: &RequestParts<'_>, origin: &str) -> bool {
    use axum::http::header;
    let origin = origin.trim().trim_end_matches('/');
    let Some((scheme, origin_authority)) = origin.split_once("://") else {
        return false; // `null` or any non-URL origin: never same-origin.
    };
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return false;
    }
    if let Some(proto) = req.headers.get("x-forwarded-proto") {
        let Ok(proto) = proto.to_str() else {
            return false;
        };
        let first = proto.split(',').next().unwrap_or("").trim();
        if !first.eq_ignore_ascii_case(scheme) {
            return false;
        }
    }
    let host = req
        .headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or(req.uri_authority);
    host.is_some_and(|h| {
        without_default_port(h.trim(), scheme)
            .eq_ignore_ascii_case(without_default_port(origin_authority, scheme))
    })
}

/// `authority` without `scheme`'s own default port (`:443` for https, `:80`
/// for http): browsers omit it from `Origin` and `Referer`, while a proxy may
/// spell it in `Host`. Any other port is kept, so it still has to match.
fn without_default_port<'a>(authority: &'a str, scheme: &str) -> &'a str {
    let default = if scheme.eq_ignore_ascii_case("https") {
        ":443"
    } else {
        ":80"
    };
    authority.strip_suffix(default).unwrap_or(authority)
}

/// THE PLUG-IN SEAM for `basic`. No `file` = `Ok(None)`; a file is loaded
/// (unreadable or malformed = startup error) and watched for changes.
pub fn from_config(
    section: &BasicSection,
    files: &WatchedFileFactory,
    allowed_origins: &[String],
) -> Result<Option<Arc<BasicProvider>>, ConfigError> {
    let Some(path) = &section.file else {
        return Ok(None);
    };
    let file = files.watch(path.clone(), UsersFile::parse)?;
    let store: Arc<dyn UserStore> = Arc::new(FileUserStore { file });
    Ok(Some(Arc::new(
        BasicProvider::new(store)?.with_allowed_origins(allowed_origins.to_vec()),
    )))
}

/// Hashes a password for the users file (`security hash --kind password`):
/// argon2id with the default parameters and a random salt, as a PHC string.
pub fn hash_secret(secret: &str) -> Result<String, ConfigError> {
    if secret.is_empty() {
        return Err(ConfigError::Invalid("password must not be empty".into()));
    }
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(secret.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|_| ConfigError::Invalid("cannot hash the password".into()))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use axum::http::HeaderMap;

    use super::*;

    fn b64(s: &str) -> String {
        const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for c in s.as_bytes().chunks(3) {
            let n = c.iter().fold(0u32, |a, &b| (a << 8) | u32::from(b)) << (8 * (3 - c.len()));
            for i in 0..4 {
                if i <= c.len() {
                    out.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    fn basic(user: &str, pw: &str) -> String {
        format!("Basic {}", b64(&format!("{user}:{pw}")))
    }

    fn users_toml(pw_alice: &str) -> String {
        format!(
            "[[user]]\nusername = \"alice\"\nhash = \"{}\"\ngroups = [\"ops\"]\ntenants = [\"t1\"]\n",
            hash_secret(pw_alice).unwrap()
        )
    }

    fn provider(pw: &str) -> BasicProvider {
        let f = UsersFile::parse(users_toml(pw).as_bytes()).unwrap();
        BasicProvider::new(Arc::new(f)).unwrap()
    }

    fn auth(p: &BasicProvider, h: Option<&str>) -> Option<Result<Principal, AuthError>> {
        let mut headers = HeaderMap::new();
        if let Some(h) = h {
            headers.insert("authorization", h.parse().unwrap());
        }
        p.authenticate(&RequestParts::new(&headers, None, "/", None))
    }

    fn reason(r: Option<Result<Principal, AuthError>>) -> AuthFailureReason {
        r.unwrap().unwrap_err().reason
    }

    fn ws_auth(
        p: &BasicProvider,
        pairs: &[(&'static str, &str)],
    ) -> Option<Result<Principal, AuthError>> {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", basic("alice", "s3cret").parse().unwrap());
        for (k, v) in pairs {
            headers.insert(*k, v.parse().unwrap());
        }
        p.authenticate(&RequestParts::new(&headers, None, "/falcon", None))
    }

    #[test]
    fn cross_origin_websocket_upgrade_is_refused() {
        let p = provider("s3cret");
        let ws = ("upgrade", "websocket");
        let host = ("host", "engine.example:8080");
        // Untrusted page: refused despite valid credentials.
        let evil = ws_auth(&p, &[ws, host, ("origin", "https://evil.example")]);
        assert_eq!(reason(evil), AuthFailureReason::InvalidCredential);
        // Opaque `null` origin (sandboxed iframe, file://) is refused.
        assert!(
            ws_auth(&p, &[ws, host, ("origin", "null")])
                .unwrap()
                .is_err()
        );
        // Same port mismatch is a different origin.
        let other_port = ws_auth(&p, &[ws, host, ("origin", "http://engine.example:9999")]);
        assert!(other_port.unwrap().is_err());
        // No Host to compare against: fail closed.
        let no_host = ws_auth(&p, &[ws, ("origin", "http://engine.example:8080")]);
        assert!(no_host.unwrap().is_err());
        // Same origin (case-insensitive host) is admitted.
        let same = ws_auth(
            &p,
            &[
                ("upgrade", "WebSocket"),
                host,
                ("origin", "http://Engine.example:8080/"),
            ],
        );
        assert_eq!(same.unwrap().unwrap().id, "alice");
        // Native client without Origin is admitted.
        assert!(ws_auth(&p, &[ws, host]).unwrap().is_ok());
        // HTTP page on the same host as an HTTPS gateway: refused via
        // X-Forwarded-Proto and via Sec-Fetch-Site.
        let xfp = ws_auth(
            &p,
            &[
                ws,
                host,
                ("x-forwarded-proto", "https"),
                ("origin", "http://engine.example:8080"),
            ],
        );
        assert!(xfp.unwrap().is_err());
        let sfs = ws_auth(&p, &[ws, host, ("sec-fetch-site", "same-site")]);
        assert!(sfs.unwrap().is_err());
        let https_same = ws_auth(
            &p,
            &[
                ws,
                host,
                ("x-forwarded-proto", "https"),
                ("origin", "https://engine.example:8080"),
                ("sec-fetch-site", "same-origin"),
            ],
        );
        assert!(https_same.unwrap().is_ok());
    }

    #[test]
    fn cross_origin_rest_request_is_refused() {
        let p = provider("s3cret");
        let host = ("host", "engine.example:8080");
        // Cross-origin form POST (no preflight) with cached credentials.
        let form = ws_auth(&p, &[host, ("origin", "https://evil.example")]);
        assert_eq!(reason(form), AuthFailureReason::InvalidCredential);
        let site = ws_auth(&p, &[host, ("sec-fetch-site", "cross-site")]);
        assert!(site.unwrap().is_err());
        // Non-http origin scheme is refused.
        let ext = ws_auth(
            &p,
            &[host, ("origin", "chrome-extension://engine.example:8080")],
        );
        assert!(ext.unwrap().is_err());
        // Same-origin console request and native client are admitted.
        let same = ws_auth(
            &p,
            &[
                host,
                ("origin", "http://engine.example:8080"),
                ("sec-fetch-site", "same-origin"),
            ],
        );
        assert!(same.unwrap().is_ok());
        assert!(
            ws_auth(&p, &[host, ("sec-fetch-site", "none")])
                .unwrap()
                .is_ok()
        );
        assert!(ws_auth(&p, &[host]).unwrap().is_ok());
    }

    #[test]
    fn cors_allow_listed_origin_is_admitted() {
        let host = ("host", "engine.example:8080");
        let cross = [
            host,
            ("origin", "https://app.example"),
            ("sec-fetch-site", "cross-site"),
        ];
        let listed = provider("s3cret").with_allowed_origins(vec!["https://app.example".into()]);
        assert!(ws_auth(&listed, &cross).unwrap().is_ok());
        // Trailing slash normalises; an unlisted origin is still refused.
        let slash = [host, ("origin", "https://app.example/")];
        assert!(ws_auth(&listed, &slash).unwrap().is_ok());
        let other = [host, ("origin", "https://evil.example")];
        assert!(ws_auth(&listed, &other).unwrap().is_err());
        // An allow-listed origin does not excuse a bad password.
        let mut headers = HeaderMap::new();
        headers.insert("authorization", basic("alice", "wrong").parse().unwrap());
        headers.insert("origin", "https://app.example".parse().unwrap());
        assert!(
            listed
                .authenticate(&RequestParts::new(&headers, None, "/", None))
                .unwrap()
                .is_err()
        );
        // `*` (permissive CORS) is no trust grant: untrusted origins are
        // still refused, while same-origin requests still pass.
        let any = provider("s3cret").with_allowed_origins(vec!["*".into()]);
        assert!(ws_auth(&any, &other).unwrap().is_err());
        assert!(ws_auth(&any, &cross).unwrap().is_err());
        let with_listed =
            provider("s3cret").with_allowed_origins(vec!["*".into(), "https://app.example".into()]);
        assert!(ws_auth(&with_listed, &cross).unwrap().is_ok());
        assert!(ws_auth(&with_listed, &other).unwrap().is_err());
        // Without an allow-list the same request is refused.
        assert!(ws_auth(&provider("s3cret"), &cross).unwrap().is_err());
    }

    /// Replace a watched file atomically (write a sibling, then rename), so
    /// the watcher never observes a truncated (and valid, empty) users file.
    fn replace_file(path: &std::path::Path, contents: &str) {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, contents).unwrap();
        std::fs::rename(&tmp, path).unwrap();
    }

    #[test]
    fn base64_round_trips() {
        for s in ["", "a", "ab", "abc", "abcd", "alice:pä ss:x"] {
            assert_eq!(decode_base64(b64(s).as_bytes()).unwrap(), s.as_bytes());
            let unpadded = b64(s).trim_end_matches('=').to_string();
            assert_eq!(decode_base64(unpadded.as_bytes()).unwrap(), s.as_bytes());
        }
        assert!(decode_base64(b"a").is_none());
        assert!(decode_base64(b"ab!c").is_none());
        assert!(decode_base64(b"a===").is_none());
        assert!(decode_base64(b"YQ=").is_none());
    }

    #[test]
    fn decisions() {
        let p = provider("s3cret");
        let ok = auth(&p, Some(&basic("alice", "s3cret"))).unwrap().unwrap();
        assert_eq!(ok.id, "alice");
        assert_eq!(ok.kind, PrincipalKind::User);
        assert_eq!(ok.provider, NAME);
        assert_eq!(ok.groups, vec!["ops"]);
        assert_eq!(ok.tenants, vec!["t1"]);
        // The scheme is case-insensitive.
        let lower = basic("alice", "s3cret").replacen("Basic", "bAsIc", 1);
        assert!(auth(&p, Some(&lower)).unwrap().is_ok());

        let bad = AuthFailureReason::InvalidCredential;
        assert_eq!(reason(auth(&p, Some(&basic("alice", "wrong")))), bad);
        assert_eq!(reason(auth(&p, Some(&basic("bob", "s3cret")))), bad);
        assert_eq!(reason(auth(&p, Some(&basic("alice", "")))), bad);

        let mal = AuthFailureReason::Malformed;
        assert_eq!(reason(auth(&p, Some("Basic !!!"))), mal);
        assert_eq!(
            reason(auth(&p, Some(&format!("Basic {}", b64("nocolon"))))),
            mal
        );
        assert_eq!(
            reason(auth(&p, Some(&format!("Basic {}", b64(":pw"))))),
            mal
        );
        assert_eq!(reason(auth(&p, Some("Basic"))), mal);

        // Other schemes and no header: not ours.
        assert!(auth(&p, None).is_none());
        assert!(auth(&p, Some("Bearer abc")).is_none());
        assert!(auth(&p, Some("Digest x")).is_none());
    }

    #[test]
    fn password_may_contain_colons() {
        let p = provider("a:b:c");
        assert!(auth(&p, Some(&basic("alice", "a:b:c"))).unwrap().is_ok());
    }

    /// Unknown user and wrong password both run exactly one verification,
    /// against a hash with the same (default) parameters, so their cost is
    /// the same. Counted with a spy, not timed.
    #[test]
    fn unknown_user_costs_a_verification() {
        thread_local! {
            static CALLS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
        }
        fn spy(hash: &str, _: &[u8]) -> bool {
            CALLS.with(|c| c.borrow_mut().push(hash.to_owned()));
            false
        }
        let mut p = provider("s3cret");
        p.verifier = spy;
        let params_of = |h: &str| {
            CALLS.with(|c| c.borrow_mut().clear());
            assert!(auth(&p, Some(h)).unwrap().is_err());
            let calls = CALLS.with(|c| c.borrow().clone());
            assert_eq!(calls.len(), 1, "exactly one verification per attempt");
            let h = PasswordHash::new(&calls[0]).unwrap();
            assert_eq!(h.algorithm, ARGON2ID_IDENT);
            h.params.to_string()
        };
        let wrong = params_of(&basic("alice", "wrong"));
        let unknown = params_of(&basic("nobody", "wrong"));
        assert_eq!(wrong, unknown);
        // The dummy is a real argon2id hash with the parameters user hashes use.
        let dummy = PasswordHash::new(&p.dummy_hash).unwrap();
        let real = hash_secret("x").unwrap();
        let real = PasswordHash::new(&real).unwrap();
        assert_eq!(dummy.algorithm, ARGON2ID_IDENT);
        assert_eq!(dummy.params, real.params);
    }

    #[test]
    fn users_file_validation() {
        assert_eq!(UsersFile::parse(b"").unwrap(), UsersFile::default());
        let h = hash_secret("pw").unwrap();
        let dup = format!(
            "[[user]]\nusername=\"a\"\nhash=\"{h}\"\n[[user]]\nusername=\"a\"\nhash=\"{h}\"\n"
        );
        assert!(UsersFile::parse(dup.as_bytes()).is_err());
        assert!(UsersFile::parse(b"[[user]]\nusername=\"a\"\nhash=\"plaintext\"\n").is_err());
        let colon = format!("[[user]]\nusername=\"a:b\"\nhash=\"{h}\"\n");
        assert!(UsersFile::parse(colon.as_bytes()).is_err());
        let extra = format!("[[user]]\nusername=\"a\"\nhash=\"{h}\"\npassword=\"x\"\n");
        assert!(UsersFile::parse(extra.as_bytes()).is_err());
        let argon2i = h.replacen("$argon2id$", "$argon2i$", 1);
        let i = format!("[[user]]\nusername=\"a\"\nhash=\"{argon2i}\"\n");
        assert!(UsersFile::parse(i.as_bytes()).is_err());
        // A salt shorter than Argon2's 8-byte minimum ("YWJj" = 3 bytes).
        let mut parts: Vec<&str> = h.split('$').collect();
        let n = parts.len();
        parts[n - 2] = "YWJj";
        let short = parts.join("$");
        let short = format!("[[user]]\nusername=\"a\"\nhash=\"{short}\"\n");
        assert!(UsersFile::parse(short.as_bytes()).is_err());
        // Syntactically PHC but incomplete or invalid argon2id hashes.
        let (prefix, _) = h.rsplit_once('$').unwrap();
        let (no_salt, _) = prefix.rsplit_once('$').unwrap();
        for bad in [
            "$argon2id".to_string(),
            "$argon2id$v=19$m=19456,t=2,p=1".to_string(),
            no_salt.to_string(),
            prefix.to_string(),
            h.replacen("v=19", "v=16", 1),
            h.replacen("m=19456", "m=1", 1),
        ] {
            let f = format!("[[user]]\nusername=\"a\"\nhash=\"{bad}\"\n");
            assert!(UsersFile::parse(f.as_bytes()).is_err(), "accepted {bad}");
        }
    }

    /// Unreadable (non-ASCII) headers are Malformed for any whitespace the
    /// readable parser accepts after the scheme, so a later `none` provider
    /// cannot admit them.
    #[test]
    fn unreadable_basic_header_is_malformed_for_every_separator() {
        let p = provider("s3cret");
        for raw in [
            &b"Basic \xff"[..],
            b"Basic\t\xff",
            b"basic\t\t\xff",
            b"BASIC \t\xff",
        ] {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::header::AUTHORIZATION,
                axum::http::HeaderValue::from_bytes(raw).unwrap(),
            );
            let parts = RequestParts::new(&h, None, "/", None);
            assert_eq!(reason(p.authenticate(&parts)), AuthFailureReason::Malformed);
            assert!(p.is_expensive(&parts));
        }
        let mut h = HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_bytes(b"Basicx\xff").unwrap(),
        );
        let parts = RequestParts::new(&h, None, "/", None);
        assert!(p.authenticate(&parts).is_none());
        assert!(!p.is_expensive(&parts));
        assert_eq!(p.challenge(), Some(CHALLENGE));
    }

    /// The users-file example in docs/security/basic.md parses.
    #[test]
    fn documented_users_file_parses() {
        let doc = include_str!("../../../../../docs/security/basic.md");
        let start = doc.find("```users-toml").unwrap() + "```users-toml".len();
        let end = start + doc[start..].find("```").unwrap();
        let f = UsersFile::parse(&doc.as_bytes()[start..end]).unwrap();
        assert!(!f.user.is_empty());
    }

    #[test]
    fn parse_errors_never_quote_the_file() {
        let secret_hash = hash_secret("topsecret").unwrap();
        let bad = format!("[[user]]\nusername=\"a\"\nhash=\"{secret_hash}\"\nbogus=1\n");
        let e = UsersFile::parse(bad.as_bytes()).unwrap_err();
        assert!(!e.contains(&secret_hash) && !e.contains("bogus"), "{e}");
    }

    #[test]
    fn hash_secret_is_salted_argon2id() {
        let a = hash_secret("pw").unwrap();
        let b = hash_secret("pw").unwrap();
        assert_ne!(a, b);
        assert!(a.starts_with("$argon2id$"));
        assert!(verify(&a, b"pw") && !verify(&a, b"pW"));
        assert!(hash_secret("").is_err());
    }

    #[test]
    fn from_config_seam() {
        let f = WatchedFileFactory::new(Duration::from_millis(20));
        assert!(
            from_config(&BasicSection::default(), &f, &[])
                .unwrap()
                .is_none()
        );
        let missing = BasicSection {
            file: Some("/nonexistent/users.toml".into()),
        };
        assert!(matches!(
            from_config(&missing, &f, &[]).unwrap_err(),
            ConfigError::File { .. }
        ));
    }

    #[test]
    #[tracing_test::traced_test]
    fn hot_reload_password_change_without_secrets_in_logs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.toml");
        let old_file = users_toml("old-password");
        std::fs::write(&path, &old_file).unwrap();
        let f = WatchedFileFactory::new(Duration::from_millis(20));
        let section = BasicSection {
            file: Some(path.clone()),
        };
        let p = from_config(&section, &f, &[]).unwrap().unwrap();
        assert!(
            auth(&p, Some(&basic("alice", "old-password")))
                .unwrap()
                .is_ok()
        );

        let new_file = users_toml("new-password");
        replace_file(&path, &new_file);
        let deadline = Instant::now() + Duration::from_secs(10);
        while auth(&p, Some(&basic("alice", "new-password")))
            .unwrap()
            .is_err()
        {
            assert!(Instant::now() < deadline, "password change not picked up");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            auth(&p, Some(&basic("alice", "old-password")))
                .unwrap()
                .is_err()
        );

        // A malformed edit keeps the last good users (and is logged).
        replace_file(
            &path,
            "[[user]]\nusername = \"alice\"\nhash = \"plain-new-password\"\n",
        );
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            auth(&p, Some(&basic("alice", "new-password")))
                .unwrap()
                .is_ok()
        );

        for secret in ["new-password", "old-password", "$argon2id$"] {
            assert!(!logs_contain(secret), "log leaked {secret}");
        }
    }
}
