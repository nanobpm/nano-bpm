//! Network-exposure defaults (issue #2299): where the gateway listens, which
//! browser origins may call it cross-origin, and whether the console authoring
//! API may be reached from a non-local peer.
//!
//! Every setting here is **secure by default** and widened only by an explicit
//! opt-in:
//!
//! | Setting | Default | Opt-in |
//! |---|---|---|
//! | listen address | `127.0.0.1` (loopback) | `--listen-all`, `--listen <ip>`, `NANOBPM_LISTEN=<ip>` |
//! | CORS | off (no `Access-Control-*` headers) | `NANOBPM_CORS_ORIGINS=<origin,origin>` or `*` |
//! | console API from a remote peer | refused | `NANOBPM_CONSOLE_REMOTE=on` |
//!
//! Each resolver is pure over its inputs (env value + argv) so the precedence
//! rules are unit-tested without touching the process environment.

use std::net::{IpAddr, Ipv4Addr};

/// Env var naming the IP address the gateway binds.
pub const LISTEN_ENV: &str = "NANOBPM_LISTEN";
/// Env var listing the browser origins allowed to call the gateway cross-origin.
pub const CORS_ORIGINS_ENV: &str = "NANOBPM_CORS_ORIGINS";
/// Env var that lets a non-local peer reach the console API.
pub const CONSOLE_REMOTE_ENV: &str = "NANOBPM_CONSOLE_REMOTE";

/// The default bind address: loopback only.
pub const DEFAULT_LISTEN_IP: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

/// Resolves the IP address to bind. Precedence: CLI (`--listen-all`,
/// `--listen <ip>`, `--listen=<ip>`; the last one wins) > `NANOBPM_LISTEN` >
/// loopback. An unparseable value is an error: silently falling back would
/// either expose the node (wrong default) or hide a typo in a deployment.
pub fn resolve_listen_ip(env: Option<&str>, args: &[String]) -> Result<IpAddr, String> {
    let mut chosen: Option<String> = None;
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == "--listen-all" {
            chosen = Some("0.0.0.0".to_string());
        } else if a == "--listen" {
            match it.next() {
                Some(v) => chosen = Some(v.clone()),
                None => return Err("--listen needs an IP address".to_string()),
            }
        } else if let Some(v) = a.strip_prefix("--listen=") {
            chosen = Some(v.to_string());
        }
    }
    let raw = match chosen {
        Some(v) => v,
        None => match env.map(str::trim).filter(|v| !v.is_empty()) {
            Some(v) => v.to_string(),
            None => return Ok(DEFAULT_LISTEN_IP),
        },
    };
    raw.trim().parse::<IpAddr>().map_err(|_| {
        format!("invalid listen address '{raw}' (expected an IP such as 127.0.0.1 or 0.0.0.0)")
    })
}

/// Resolved cross-origin policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CorsPolicy {
    /// No CORS headers (the default): browsers apply the same-origin policy.
    Off,
    /// Any origin (`NANOBPM_CORS_ORIGINS=*`), an explicit operator choice.
    Any,
    /// Exactly these origins (scheme + host + port, no trailing slash).
    Origins(Vec<String>),
}

/// Resolves the CORS policy from `NANOBPM_CORS_ORIGINS` (comma-separated).
/// Unset, empty or `off` means CORS off.
pub fn resolve_cors(env: Option<&str>) -> CorsPolicy {
    let Some(raw) = env.map(str::trim).filter(|v| !v.is_empty()) else {
        return CorsPolicy::Off;
    };
    if raw.eq_ignore_ascii_case("off") {
        return CorsPolicy::Off;
    }
    let origins: Vec<String> = raw
        .split(',')
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if origins.iter().any(|o| o == "*") {
        return CorsPolicy::Any;
    }
    if origins.is_empty() {
        CorsPolicy::Off
    } else {
        CorsPolicy::Origins(origins)
    }
}

/// Whether the console API may be reached from a non-local peer
/// (`NANOBPM_CONSOLE_REMOTE=on|true|1|yes`). Default `false`.
pub fn resolve_console_remote(env: Option<&str>) -> bool {
    matches!(
        env.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("on" | "true" | "1" | "yes")
    )
}

/// Whether a gateway bound to `listen_ip` also needs an IPv4-loopback
/// companion listener on the same port. The server's own internal clients
/// (spawned workers, trigger drivers, the console proxies) dial
/// `127.0.0.1:<port>`; a bind to `::1` or to one specific interface address
/// does not accept that, so those clients would silently fail to connect.
/// `0.0.0.0` covers IPv4 loopback; `::` does only when the socket is
/// dual-stack, which is not guaranteed (IPv6-only by default on Windows, and
/// under Linux `net.ipv6.bindv6only`), so the caller must probe it.
/// Loopback-only, so it never widens exposure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopbackCompanion {
    /// The bind already accepts `127.0.0.1`.
    No,
    /// The bind can never accept `127.0.0.1`.
    Yes,
    /// The IPv6 wildcard: needed iff `127.0.0.1:<port>` is not reachable.
    IfUnreachable,
}

pub fn needs_loopback_companion(listen_ip: IpAddr) -> LoopbackCompanion {
    match listen_ip {
        IpAddr::V4(v4) if v4.is_unspecified() || v4 == Ipv4Addr::LOCALHOST => LoopbackCompanion::No,
        IpAddr::V6(v6) if v6.is_unspecified() => LoopbackCompanion::IfUnreachable,
        _ => LoopbackCompanion::Yes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn listen_defaults_to_loopback() {
        assert_eq!(resolve_listen_ip(None, &[]), Ok(DEFAULT_LISTEN_IP));
        assert_eq!(resolve_listen_ip(Some(""), &[]), Ok(DEFAULT_LISTEN_IP));
    }

    #[test]
    fn listen_env_and_flags() {
        let all: IpAddr = "0.0.0.0".parse().unwrap();
        assert_eq!(resolve_listen_ip(Some("0.0.0.0"), &[]), Ok(all));
        assert_eq!(resolve_listen_ip(None, &args(&["--listen-all"])), Ok(all));
        assert_eq!(
            resolve_listen_ip(Some("0.0.0.0"), &args(&["--listen", "127.0.0.1"])),
            Ok(DEFAULT_LISTEN_IP)
        );
        assert_eq!(
            resolve_listen_ip(None, &args(&["--listen=::1"])),
            Ok("::1".parse().unwrap())
        );
    }

    #[test]
    fn listen_rejects_garbage() {
        assert!(resolve_listen_ip(Some("everywhere"), &[]).is_err());
        assert!(resolve_listen_ip(None, &args(&["--listen"])).is_err());
    }

    #[test]
    fn cors_is_off_by_default() {
        assert_eq!(resolve_cors(None), CorsPolicy::Off);
        assert_eq!(resolve_cors(Some("off")), CorsPolicy::Off);
        assert_eq!(resolve_cors(Some(" , ")), CorsPolicy::Off);
    }

    #[test]
    fn cors_allowlist() {
        assert_eq!(resolve_cors(Some("*")), CorsPolicy::Any);
        assert_eq!(
            resolve_cors(Some("http://localhost:5173/, https://ide.example")),
            CorsPolicy::Origins(vec![
                "http://localhost:5173".into(),
                "https://ide.example".into()
            ])
        );
    }

    #[test]
    fn console_remote_is_opt_in() {
        assert!(!resolve_console_remote(None));
        assert!(!resolve_console_remote(Some("off")));
        assert!(resolve_console_remote(Some("on")));
        assert!(resolve_console_remote(Some("TRUE")));
    }

    #[test]
    fn loopback_companion_only_when_v4_loopback_is_unreachable() {
        for ip in ["127.0.0.1", "0.0.0.0"] {
            assert_eq!(
                needs_loopback_companion(ip.parse().unwrap()),
                LoopbackCompanion::No,
                "{ip}"
            );
        }
        // `::` may be IPv6-only (Windows default, Linux bindv6only).
        assert_eq!(
            needs_loopback_companion("::".parse().unwrap()),
            LoopbackCompanion::IfUnreachable
        );
        for ip in ["::1", "10.1.2.3", "192.168.0.7", "fe80::1"] {
            assert_eq!(
                needs_loopback_companion(ip.parse().unwrap()),
                LoopbackCompanion::Yes,
                "{ip}"
            );
        }
    }
}
