//! Peer addresses for the dedicated internal cluster listener (issue #2674).
//!
//! `NANOBPMN_NODES` lists every node's public base URL. A node's internal
//! `/cluster` listener sits on the same host, on the port derived by
//! [`crate::cluster_channel_kernel::internal_port`]. These helpers are the one
//! implementation of that mapping, shared by the listener (which port to bind)
//! and every dialler (the Raft uplink and the console's peer probes).

use crate::cluster_channel_kernel::internal_port;

/// Splits `url` into `(scheme, authority, tail)`; `scheme` is lowercased and
/// empty for a bare `host:port`.
fn split(url: &str) -> (String, &str, &str) {
    let (scheme, rest) = match url.find("://") {
        Some(i) => (url[..i].to_ascii_lowercase(), &url[i + 3..]),
        None => (String::new(), url),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    (scheme, authority, tail)
}

/// Splits an authority's host part into `(userinfo@host, explicit port)`.
fn host_and_port(authority: &str) -> (&str, Option<&str>) {
    let host_start = authority.rfind('@').map_or(0, |i| i + 1);
    let host_part = &authority[host_start..];
    let colon = match host_part.rfind(']') {
        Some(close) => host_part[close..].find(':').map(|c| close + c),
        None => host_part.rfind(':'),
    };
    match colon {
        Some(c) => (&authority[..host_start + c], Some(&host_part[c + 1..])),
        None => (authority, None),
    }
}

/// The public port a node base URL advertises: its explicit port, else its
/// scheme's default (80 for `http`/`ws` and a bare host, 443 for
/// `https`/`wss`). `None` for an unparsable port.
pub fn advertised_port(base_url: &str) -> Option<u16> {
    let (scheme, authority, _) = split(base_url.trim());
    match host_and_port(authority).1 {
        Some(p) => p.parse().ok(),
        None => match scheme.as_str() {
            "https" | "wss" => Some(443),
            "http" | "ws" | "" => Some(80),
            _ => None,
        },
    }
}

/// The base URL of a node's internal cluster listener: `base_url` with its port
/// replaced by the derived internal port (`http://h:8080` → `http://h:9080`).
/// The public URL's path, query and fragment are dropped: the internal
/// listener mounts `/cluster` and the peer probes at its root. `None` when the port cannot be derived; callers must then fail rather than
/// dial the public port.
pub fn internal_base_url(base_url: &str) -> Option<String> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let port = internal_port(advertised_port(trimmed)?)?;
    let (_, authority, tail) = split(trimmed);
    let (host, _) = host_and_port(authority);
    let prefix_len = trimmed.len() - authority.len() - tail.len();
    Some(format!("{}{host}:{port}", &trimmed[..prefix_len]))
}

/// Whether a node base URL names a loopback host (`localhost`, `127.0.0.0/8`,
/// `::1`). Anything else (another IP or a DNS name) is treated as remote.
pub fn is_loopback_host(base_url: &str) -> bool {
    let (_, authority, _) = split(base_url.trim());
    let (host, _) = host_and_port(authority);
    let host = host.rsplit('@').next().unwrap_or(host);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// The peers (other than `self_id`) a node bound on `bind_ip` cannot be
/// reached by: every peer on another host when `bind_ip` is loopback, else
/// none. Used for the startup warning that a cross-host cluster is bound to
/// loopback only (the default, issue #2299), which would never form.
pub fn remote_peers_unreachable_from_loopback(
    bind_ip: std::net::IpAddr,
    peers: &[String],
    self_id: usize,
) -> Vec<&str> {
    if !bind_ip.is_loopback() {
        return Vec::new();
    }
    peers
        .iter()
        .enumerate()
        .filter(|(i, p)| *i != self_id && !is_loopback_host(p))
        .map(|(_, p)| p.as_str())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_host_detection() {
        for u in [
            "http://127.0.0.1:8080",
            "http://localhost:1",
            "https://[::1]:8443/x",
            "127.0.0.5:80",
            "http://u@127.0.0.1:1",
        ] {
            assert!(is_loopback_host(u), "{u}");
        }
        for u in [
            "http://10.0.0.2:8080",
            "http://node-a:8080",
            "https://[2001:db8::1]:1",
            "http://0.0.0.0:1",
        ] {
            assert!(!is_loopback_host(u), "{u}");
        }
    }

    #[test]
    fn loopback_bind_with_remote_peers_is_reported() {
        let peers: Vec<String> = [
            "http://10.0.0.1:8080",
            "http://10.0.0.2:8080",
            "http://127.0.0.1:8082",
        ]
        .map(String::from)
        .to_vec();
        let lo: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let any: std::net::IpAddr = "0.0.0.0".parse().unwrap();
        assert_eq!(
            remote_peers_unreachable_from_loopback(lo, &peers, 0),
            vec!["http://10.0.0.2:8080"]
        );
        assert!(remote_peers_unreachable_from_loopback(any, &peers, 0).is_empty());
        let local: Vec<String> = ["http://127.0.0.1:1", "http://localhost:2"]
            .map(String::from)
            .to_vec();
        assert!(remote_peers_unreachable_from_loopback(lo, &local, 0).is_empty());
    }

    #[test]
    fn derives_the_internal_base_url_on_the_same_host() {
        assert_eq!(
            internal_base_url("http://10.0.0.2:8080").as_deref(),
            Some("http://10.0.0.2:9080")
        );
        assert_eq!(
            internal_base_url("http://node-a:8080/").as_deref(),
            Some("http://node-a:9080")
        );
        assert_eq!(
            internal_base_url("https://node").as_deref(),
            Some("https://node:1443")
        );
        assert_eq!(
            internal_base_url("http://node").as_deref(),
            Some("http://node:1080")
        );
        assert_eq!(
            internal_base_url("http://[::1]:8080").as_deref(),
            Some("http://[::1]:9080")
        );
        assert_eq!(
            internal_base_url("http://[::1]").as_deref(),
            Some("http://[::1]:1080")
        );
        assert_eq!(
            internal_base_url("http://u:pw@h:8080/base").as_deref(),
            Some("http://u:pw@h:9080")
        );
        assert_eq!(internal_base_url("h:8080").as_deref(), Some("h:9080"));
        assert_eq!(
            internal_base_url("http://h:8080/base/?q=1#f").as_deref(),
            Some("http://h:9080")
        );
        assert_eq!(
            internal_base_url("http://h:8080?q").as_deref(),
            Some("http://h:9080")
        );
        assert_eq!(
            internal_base_url("HTTP://h:8080").as_deref(),
            Some("HTTP://h:9080")
        );
    }

    #[test]
    fn refuses_underivable_ports() {
        assert_eq!(internal_base_url("http://h:65000"), None);
        assert_eq!(internal_base_url("http://h:notaport"), None);
        assert_eq!(internal_base_url("ftp://h"), None);
    }

    #[test]
    fn advertised_port_defaults_by_scheme() {
        assert_eq!(advertised_port("http://h"), Some(80));
        assert_eq!(advertised_port("https://h"), Some(443));
        assert_eq!(advertised_port("http://h:8080/"), Some(8080));
        assert_eq!(advertised_port("h:7000"), Some(7000));
    }
}
