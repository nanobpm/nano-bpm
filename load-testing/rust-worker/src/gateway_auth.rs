//! Shared gateway authentication for every load-testing binary (issue #2299).
//!
//! A node listening beyond loopback requires `Authorization: Bearer <token>`
//! (`NANOBPM_API_TOKEN`). The harness reads the shared token from
//! `NANO_API_TOKEN` — the same variable `scripts/deploy.sh` forwards to the
//! nodes — and sends it on every REST call through a `reqwest` client with a
//! default `Authorization` header (the SDK's own strategies are only
//! OAUTH/BASIC/NONE).
//!
//! The SDK's Falcon command-stream WebSocket dial carries no headers, so it
//! cannot authenticate. `client_options` therefore refuses `TRANSPORT=stream`
//! against a non-loopback gateway (where the node would answer 401) instead of
//! letting the run fail later with an opaque connect error.

use camunda_orchestration_sdk::CamundaOptions;

/// Env var holding the shared bearer token (same name `deploy.sh` uses).
pub const TOKEN_ENV: &str = "NANO_API_TOKEN";

/// True when `base_url`'s host is a loopback address (the node's loopback
/// exemption applies and no token is needed).
pub fn is_loopback_url(base_url: &str) -> bool {
    let after = base_url.split("://").nth(1).unwrap_or(base_url);
    let authority = after.split(['/', '?', '#']).next().unwrap_or(after);
    let authority = authority.rsplit('@').next().unwrap_or(authority);
    let host = if let Some(rest) = authority.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else {
        authority.split(':').next().unwrap_or(authority)
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V6(v6)) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

/// Decide the auth setup: `Ok(Some(header))` to send a bearer, `Ok(None)` for
/// none, `Err` when the run cannot authenticate.
pub fn resolve(
    base_url: &str,
    token: Option<&str>,
    stream: bool,
) -> Result<Option<String>, String> {
    let token = token.map(str::trim).filter(|t| !t.is_empty());
    if is_loopback_url(base_url) {
        return Ok(token.map(|t| format!("Bearer {t}")));
    }
    let Some(t) = token else {
        return Err(format!(
            "{base_url} is not loopback, so the node requires a bearer token: set {TOKEN_ENV}"
        ));
    };
    if stream {
        return Err(format!(
            "TRANSPORT=stream cannot authenticate to {base_url}: the SDK's command-stream \
             WebSocket sends no Authorization header. Use TRANSPORT=rest, or run the \
             harness on the node with BASE_URL=http://127.0.0.1:<port>"
        ));
    }
    Ok(Some(format!("Bearer {t}")))
}

/// Build the SDK options for `base_url`, authenticating with `NANO_API_TOKEN`.
/// Exits the process with a clear message when the run cannot authenticate.
pub fn client_options(base_url: &str, stream: bool) -> CamundaOptions {
    let token = std::env::var(TOKEN_ENV).ok();
    let auth = match resolve(base_url, token.as_deref(), stream) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let opts = CamundaOptions::new()
        .with("CAMUNDA_REST_ADDRESS", base_url.to_string())
        .with("CAMUNDA_AUTH_STRATEGY", "NONE");
    let Some(value) = auth else { return opts };
    let mut headers = reqwest::header::HeaderMap::new();
    let mut hv = match reqwest::header::HeaderValue::from_str(&value) {
        Ok(v) => v,
        Err(_) => {
            eprintln!("{TOKEN_ENV} contains characters not valid in an HTTP header");
            std::process::exit(2);
        }
    };
    hv.set_sensitive(true);
    headers.insert(reqwest::header::AUTHORIZATION, hv);
    match reqwest::Client::builder().default_headers(headers).build() {
        Ok(c) => opts.with_http_client(c),
        Err(e) => {
            eprintln!("build http client: {e}");
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_detection() {
        for u in [
            "http://127.0.0.1:8080",
            "http://localhost:8080/",
            "http://[::1]:8080",
            "http://[::ffff:127.0.0.1]:8080",
        ] {
            assert!(is_loopback_url(u), "{u}");
        }
        for u in [
            "http://10.128.0.19:8080",
            "http://127.0.0.1.evil:8080",
            "http://[::2]:8080",
        ] {
            assert!(!is_loopback_url(u), "{u}");
        }
    }

    #[test]
    fn remote_requires_token_and_rest() {
        let tok = "t".repeat(32);
        assert!(resolve("http://10.0.0.1:8080", None, false).is_err());
        assert!(resolve("http://10.0.0.1:8080", Some(&tok), true).is_err());
        assert_eq!(
            resolve("http://10.0.0.1:8080", Some(&tok), false).unwrap(),
            Some(format!("Bearer {tok}"))
        );
        assert_eq!(resolve("http://127.0.0.1:8080", None, true).unwrap(), None);
    }
}
