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
            match PasswordHash::new(&u.hash) {
                Ok(h) if h.algorithm == ARGON2ID_IDENT => {}
                _ => return Err(format!("user #{i}: hash is not an argon2id PHC string")),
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
        Ok(Self { store, dummy_hash })
    }

    fn reject(reason: AuthFailureReason) -> Option<Result<Principal, AuthError>> {
        Some(Err(AuthError::new(NAME, reason)))
    }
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

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let header = req.headers.get(axum::http::header::AUTHORIZATION)?;
        let Ok(value) = header.to_str() else {
            // Unreadable header: ours only if it claims the Basic scheme.
            let claims_basic = header
                .as_bytes()
                .get(..6)
                .is_some_and(|p| p.eq_ignore_ascii_case(b"basic "));
            return claims_basic.then(|| Err(AuthError::new(NAME, AuthFailureReason::Malformed)));
        };
        let Some((username, password)) = parse_basic(value)? else {
            return Self::reject(AuthFailureReason::Malformed);
        };
        let user = self.store.find(&username);
        // Always exactly one argon2 verification, known user or not.
        let hash = user.as_ref().map_or(self.dummy_hash.as_str(), |u| &u.hash);
        let ok = verify(hash, &password);
        match user {
            Some(u) if ok => {
                let mut p = Principal::new(u.username, PrincipalKind::User, NAME);
                p.groups = u.groups;
                p.tenants = u.tenants;
                Some(Ok(p))
            }
            _ => Self::reject(AuthFailureReason::InvalidCredential),
        }
    }
}

/// THE PLUG-IN SEAM for `basic`. No `file` = `Ok(None)`; a file is loaded
/// (unreadable or malformed = startup error) and watched for changes.
pub fn from_config(
    section: &BasicSection,
    files: &WatchedFileFactory,
) -> Result<Option<Arc<BasicProvider>>, ConfigError> {
    let Some(path) = &section.file else {
        return Ok(None);
    };
    let file = files.watch(path.clone(), UsersFile::parse)?;
    let store: Arc<dyn UserStore> = Arc::new(FileUserStore { file });
    Ok(Some(Arc::new(BasicProvider::new(store)?)))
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

    /// Unknown user and wrong password both run one argon2 verification with
    /// the same (default) parameters, so their cost is the same order.
    #[test]
    fn unknown_user_costs_a_verification() {
        let p = provider("s3cret");
        let time = |h: &str| {
            let t = Instant::now();
            for _ in 0..3 {
                let _ = auth(&p, Some(h));
            }
            t.elapsed()
        };
        let wrong = time(&basic("alice", "wrong"));
        let unknown = time(&basic("nobody", "wrong"));
        let (lo, hi) = if wrong < unknown {
            (wrong, unknown)
        } else {
            (unknown, wrong)
        };
        assert!(hi < lo * 4, "wrong={wrong:?} unknown={unknown:?}");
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
        assert!(from_config(&BasicSection::default(), &f).unwrap().is_none());
        let missing = BasicSection {
            file: Some("/nonexistent/users.toml".into()),
        };
        assert!(matches!(
            from_config(&missing, &f).unwrap_err(),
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
        let p = from_config(&section, &f).unwrap().unwrap();
        assert!(
            auth(&p, Some(&basic("alice", "old-password")))
                .unwrap()
                .is_ok()
        );

        let new_file = users_toml("new-password");
        std::fs::write(&path, &new_file).unwrap();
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
        std::fs::write(
            &path,
            "[[user]]\nusername = \"alice\"\nhash = \"plain-new-password\"\n",
        )
        .unwrap();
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
