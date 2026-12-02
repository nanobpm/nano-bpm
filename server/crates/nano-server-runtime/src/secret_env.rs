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
pub fn secret_env_prefix(env: Option<&str>) -> String {
    env.unwrap_or(DEFAULT_SECRET_ENV_PREFIX).to_string()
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
    name_looks_secret(name) || (!secret_prefix.is_empty() && name.starts_with(secret_prefix))
}

/// Redacts credentials embedded in a configuration value: the userinfo of
/// every URL (`scheme://user:pass@host` → `scheme://***@host`) and the value
/// of every credential-looking query parameter (`?token=x` → `?token=***`).
/// Handles comma-separated lists (e.g. `NANOBPMN_NODES`). Values without a
/// URL are returned unchanged.
pub fn redact_value(value: &str) -> String {
    value
        .split(',')
        .map(redact_one)
        .collect::<Vec<_>>()
        .join(",")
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
                    Some((k, _)) if name_looks_secret(k) => format!("{k}={REDACTED}"),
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
        assert_eq!(secret_env_prefix(None), DEFAULT_SECRET_ENV_PREFIX);
        assert_eq!(secret_env_prefix(Some("X_")), "X_");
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
        ];
        for (input, want) in cases {
            let got = redact_value(input);
            assert_eq!(got, want, "{input}");
            assert!(!got.contains("hunter2") && !got.contains("s3cr3t"), "{got}");
        }
    }
}
