//! Secret hygiene for configuration that the server echoes (issue #2299).
//!
//! The single source of truth for (a) where job secrets live in the process
//! environment, (b) which env var *names* denote a credential, and (c) how a
//! configuration *value* is redacted before it reaches a console response,
//! a log line or a config dump. Every echo site goes through these helpers so
//! a secret cannot reach an output through a path that forgot to filter.

/// The env var that overrides the job secret store's env-var prefix.
pub const SECRET_ENV_PREFIX_ENV: &str = "NANOBPMN_SECRET_ENV_PREFIX";

/// The default job secret prefix: secret `TOKEN` is read from
/// `NANOBPMN_SECRET_TOKEN`.
pub const DEFAULT_SECRET_ENV_PREFIX: &str = "NANOBPMN_SECRET_";

/// The placeholder that replaces a redacted value.
pub const REDACTED: &str = "***";

/// The job secret store's prefix, given the value of
/// [`SECRET_ENV_PREFIX_ENV`] (unset → [`DEFAULT_SECRET_ENV_PREFIX`]).
///
/// An empty (or all-whitespace) prefix is refused: it would let a secret
/// reference read *any* process env var (cloud credentials, the API token),
/// and would make every env var count as "inside the store". Callers fail
/// closed on the error.
pub fn secret_env_prefix(env: Option<&str>) -> Result<String, String> {
    match env {
        None => Ok(DEFAULT_SECRET_ENV_PREFIX.to_string()),
        Some(p) if p.trim().is_empty() => Err(format!(
            "{SECRET_ENV_PREFIX_ENV} is set but empty: an empty prefix would expose every \
             environment variable as a job secret; unset it or use a prefix such as \
             {DEFAULT_SECRET_ENV_PREFIX}"
        )),
        Some(p) => Ok(p.to_string()),
    }
}

/// Name fragments that mark an env var (or URL query key) as a credential.
const CREDENTIAL_WORDS: [&str; 14] = [
    "SECRET",
    "TOKEN",
    "PASSWORD",
    "PASSWD",
    "PASS",
    "PWD",
    "CREDENTIAL",
    "KEY",
    "AUTH",
    "BEARER",
    "CERT",
    "PRIVATE",
    "SIGNATURE",
    "COOKIE",
];

/// Whether `name` looks like a credential (case-insensitive).
pub fn name_looks_secret(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    CREDENTIAL_WORDS.iter().any(|w| upper.contains(w))
}

/// Whether env var `name` may hold a secret: a credential-looking name, or a
/// name inside the job secret store (`secret_prefix`, which an operator can
/// move to a neutral prefix such as `NANOBPMN_APP_`).
pub fn env_name_is_secret(name: &str, secret_prefix: &str) -> bool {
    // An empty prefix (refused by `secret_env_prefix`, but defended here too)
    // makes the store read the whole environment, so every name is secret.
    name_looks_secret(name) || name.starts_with(secret_prefix)
}

/// Redacts credentials embedded in a configuration value: the userinfo of
/// every URL (`scheme://user:pass@host` → `scheme://***@host`) and the value
/// of every credential-looking query parameter (`?token=x` → `?token=***`).
/// Handles comma-separated URL lists (e.g. `NANOBPMN_NODES`). Values without
/// a URL are returned unchanged.
///
/// A list item starts only at a comma followed by `scheme://`: a comma inside
/// a password (`user:pa,ss@host`) or a query value (`?token=a,b`) is part of
/// the secret, and splitting there would leave half of it unredacted.
pub fn redact_value(value: &str) -> String {
    list_items(value)
        .into_iter()
        .map(redact_one)
        .collect::<Vec<_>>()
        .join(",")
}

/// Splits `value` at each comma followed (after optional whitespace, which
/// `cluster.rs` trims from each peer URL) by `scheme://`.
fn list_items(value: &str) -> Vec<&str> {
    let mut items = Vec::new();
    let mut start = 0;
    for (i, c) in value.char_indices() {
        if c == ',' && i > start && starts_with_scheme(value[i + 1..].trim_start()) {
            items.push(&value[start..i]);
            start = i + 1;
        }
    }
    items.push(&value[start..]);
    items
}

/// Whether `s` begins with an RFC 3986 `scheme://`.
fn starts_with_scheme(s: &str) -> bool {
    let Some(end) = s.find("://") else {
        return false;
    };
    let scheme = &s[..end];
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

fn redact_one(item: &str) -> String {
    let Some(scheme_end) = item.find("://") else {
        return item.to_string();
    };
    let (scheme, rest) = item.split_at(scheme_end + 3);
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(authority_end);
    let authority = match authority.rfind('@') {
        Some(at) => format!("{REDACTED}{}", &authority[at..]),
        None => authority.to_string(),
    };
    let tail = match tail.split_once('?') {
        Some((path, query)) => {
            let (query, fragment) = match query.split_once('#') {
                Some((q, f)) => (q, Some(f)),
                None => (query, None),
            };
            let query = query
                .split('&')
                .map(|pair| match pair.split_once('=') {
                    Some((k, _)) if name_looks_secret(&decode_query_key(k)) => {
                        format!("{k}={REDACTED}")
                    }
                    _ => pair.to_string(),
                })
                .collect::<Vec<_>>()
                .join("&");
            match fragment {
                Some(f) => format!("{path}?{query}#{f}"),
                None => format!("{path}?{query}"),
            }
        }
        None => tail.to_string(),
    };
    format!("{scheme}{authority}{tail}")
}

/// A query key as URL query parsing sees it (`application/x-www-form-urlencoded`:
/// `%XX` escapes decoded, `+` as a space), so `%74oken` is classified as
/// `token`. Invalid escapes are kept literally; non-UTF-8 bytes are replaced.
/// Only used to classify: the redacted output keeps the original spelling.
fn decode_query_key(key: &str) -> String {
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let hex = |j: usize| bytes.get(j).and_then(|c| (*c as char).to_digit(16));
        match (b, hex(i + 1), hex(i + 2)) {
            (b'%', Some(hi), Some(lo)) => {
                out.push(u8::try_from(hi * 16 + lo).unwrap_or(b'?'));
                i += 3;
            }
            (b'+', _, _) => {
                out.push(b' ');
                i += 1;
            }
            _ => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_names() {
        for n in [
            "NANOBPMN_CLUSTER_SECRET",
            "NANOBPM_API_TOKEN",
            "NANOBPMN_DB_PASSWORD",
            "NANOBPMN_DB_PASS",
            "NANOBPMN_AUTH",
            "nanobpmn_apikey",
            "NANOBPMN_TLS_PRIVATE",
        ] {
            assert!(name_looks_secret(n), "{n}");
        }
        for n in ["NANOBPMN_NODE_BIN", "NANOBPMN_SLA_MODE", "PORT"] {
            assert!(!name_looks_secret(n), "{n}");
        }
    }

    #[test]
    fn secret_store_prefix_is_secret_even_with_a_neutral_name() {
        assert!(env_name_is_secret(
            "NANOBPMN_SECRET_DB",
            DEFAULT_SECRET_ENV_PREFIX
        ));
        assert!(env_name_is_secret("NANOBPMN_APP_DB", "NANOBPMN_APP_"));
        assert!(!env_name_is_secret("NANOBPMN_NODE_BIN", "NANOBPMN_APP_"));
        // An empty prefix reads the whole environment: everything is secret.
        assert!(env_name_is_secret("NANOBPMN_APP_DB", ""));
        assert!(env_name_is_secret("NANOBPMN_NODE_BIN", ""));
        assert_eq!(
            secret_env_prefix(None).as_deref(),
            Ok(DEFAULT_SECRET_ENV_PREFIX)
        );
        assert_eq!(secret_env_prefix(Some("X_")).as_deref(), Ok("X_"));
    }

    #[test]
    fn percent_encoded_query_keys_are_classified_decoded_and_kept_verbatim() {
        for (input, want) in [
            (
                "https://service.example/?%74oken=hunter2",
                "https://service.example/?%74oken=***",
            ),
            (
                "https://s.example/p?a=1&%70%61%73%73word=x#f",
                "https://s.example/p?a=1&%70%61%73%73word=***#f",
            ),
            (
                "https://s.example/?api%4Bey=x",
                "https://s.example/?api%4Bey=***",
            ),
            (
                "https://s.example/?%zz=1&q=%74oken",
                "https://s.example/?%zz=1&q=%74oken",
            ),
        ] {
            assert_eq!(redact_value(input), want, "{input}");
        }
        assert_eq!(decode_query_key("a+b%2"), "a b%2");
    }

    #[test]
    fn redacts_every_url_in_a_list_with_whitespace_after_commas() {
        for (input, want) in [
            (
                "http://n1:8080, http://bob:hunter2@n2:8080",
                "http://n1:8080, http://***@n2:8080",
            ),
            (
                "http://a:p1@n1:8080 ,\t http://b:p2@n2:8080",
                "http://***@n1:8080 ,\t http://***@n2:8080",
            ),
            (
                "http://n1:8080,\n  https://c:p3@n3:8080/x?token=t",
                "http://n1:8080,\n  https://***@n3:8080/x?token=***",
            ),
        ] {
            let got = redact_value(input);
            assert_eq!(got, want);
            assert!(!got.contains("hunter2") && !got.contains("p1") && !got.contains("p3"));
        }
    }

    #[test]
    fn empty_secret_prefix_is_refused() {
        for p in ["", " ", "\t"] {
            assert!(secret_env_prefix(Some(p)).is_err(), "{p:?}");
        }
    }

    #[test]
    fn redacts_url_userinfo_and_secret_query_params() {
        let cases = [
            (
                "postgres://bob:hunter2@db:5432/app",
                "postgres://***@db:5432/app",
            ),
            (
                "http://a:s3cr3t@n1:8080,http://n2:8080",
                "http://***@n1:8080,http://n2:8080",
            ),
            (
                "http://n1/x?token=s3cr3t&mode=a#f",
                "http://n1/x?token=***&mode=a#f",
            ),
            ("file:/var/lib/read.db", "file:/var/lib/read.db"),
            ("/var/lib/read.db", "/var/lib/read.db"),
            ("latency", "latency"),
            // A comma inside the secret must not split it (#2299).
            (
                "postgres://bob:hun,ter2@db:5432/app",
                "postgres://***@db:5432/app",
            ),
            (
                "http://n1/x?token=s3c,r3t&mode=a",
                "http://n1/x?token=***&mode=a",
            ),
            (
                "http://a:hu,nter2@n1:8080,https://b:s3,cr3t@n2:8080",
                "http://***@n1:8080,https://***@n2:8080",
            ),
            ("a,b,c", "a,b,c"),
        ];
        for (input, want) in cases {
            let got = redact_value(input);
            assert_eq!(got, want, "{input}");
            for leak in [
                "hunter2", "s3cr3t", "hun", "ter2", "s3c", "r3t", "nter2", "cr3t",
            ] {
                assert!(!got.contains(leak), "{input} -> {got}");
            }
        }
    }
}
