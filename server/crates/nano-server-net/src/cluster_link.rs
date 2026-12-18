//! `/cluster` link visibility and handshake admission (issue #2454).
//!
//! * **Visibility.** Every completed peer TLS handshake is logged with the
//!   signature scheme the peer authenticated with and the key-exchange group,
//!   and counted per `(direction, scheme, group)` for
//!   [`prometheus_text`]. In TLS 1.3 a key's scheme is fixed by its type
//!   (ML-DSA-65 → `ML_DSA_65`, P-384 → `ECDSA_NISTP384_SHA384`), so it is read
//!   from the peer's certificate.
//! * **Admission.** Before a handshake can make this node sign anything, the
//!   source address must be a configured peer (when a peer list is known) and
//!   within a per-address handshake rate ([`kernel::admit_handshake`]). A
//!   host that is not a peer gets no handshake at all, so it cannot collect
//!   signatures for a side-channel attack (ePrint 2026/472).

use std::collections::{BTreeMap, HashMap};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use crate::cluster_ca;
use crate::cluster_tls_kernel as kernel;

/// Which side of a link this node was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LinkDirection {
    /// This node accepted the connection.
    Inbound,
    /// This node dialled the peer.
    Outbound,
}

impl LinkDirection {
    fn as_str(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::Outbound => "outbound",
        }
    }
}

/// The negotiated security of one link.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LinkSecurity {
    /// The signature scheme the peer authenticated with (`ML_DSA_65`,
    /// `ECDSA_NISTP384_SHA384`, or `unknown`).
    pub peer_signature: String,
    /// The key-exchange group (`X25519MLKEM768`, …, or `unknown`).
    pub key_exchange: String,
}

/// Process-wide `/cluster` TLS counters.
#[derive(Debug, Default)]
pub struct LinkStats {
    links: Mutex<BTreeMap<(LinkDirection, LinkSecurity), u64>>,
    /// Handshake signatures made by a files-mode leaf past its signature cap
    /// (auto mode rotates instead, so never adds here).
    pub leaf_over_cap_signatures: AtomicU64,
    /// Auto-mode leaves replaced at their signature cap (issue #2746).
    pub leaf_rotations: AtomicU64,
    /// Connections refused before the handshake: source not a peer.
    pub refused_non_peer: AtomicU64,
    /// Connections refused before the handshake: handshake rate exceeded.
    pub refused_rate_limited: AtomicU64,
    /// Connections refused before the handshake: the node-wide handshake
    /// ceiling was exceeded (issue #2746).
    pub refused_global_rate_limited: AtomicU64,
}

/// The process-wide [`LinkStats`].
pub fn link_stats() -> &'static LinkStats {
    static STATS: OnceLock<LinkStats> = OnceLock::new();
    STATS.get_or_init(LinkStats::default)
}

/// Reads the negotiated security of a finished handshake.
pub fn describe(conn: &rustls::CommonState) -> LinkSecurity {
    let key_exchange = conn
        .negotiated_key_exchange_group()
        .map(|g| format!("{:?}", g.name()))
        .unwrap_or_else(|| "unknown".into());
    let peer_signature = conn
        .peer_certificates()
        .and_then(|chain| chain.first())
        .and_then(|leaf| cluster_ca::cert_sig_alg(leaf).ok().flatten())
        .map(|alg| format!("{:?}", cluster_ca::sig_alg_scheme(alg)))
        .unwrap_or_else(|| "unknown".into());
    LinkSecurity {
        peer_signature,
        key_exchange,
    }
}

/// Logs and counts one established `/cluster` link.
pub fn record_link(
    direction: LinkDirection,
    conn: &rustls::CommonState,
    peer: &str,
) -> LinkSecurity {
    let sec = describe(conn);
    tracing::info!(
        direction = direction.as_str(),
        peer,
        peer_signature = %sec.peer_signature,
        key_exchange = %sec.key_exchange,
        "cluster TLS link established"
    );
    let mut links = link_stats().links.lock().unwrap_or_else(|e| e.into_inner());
    let n = links.entry((direction, sec.clone())).or_insert(0);
    *n = n.saturating_add(1);
    sec
}

/// Prometheus exposition of the `/cluster` TLS counters.
pub fn prometheus_text() -> String {
    let stats = link_stats();
    let mut out = String::from(
        "# HELP nanobpm_cluster_tls_links_total Established /cluster TLS links by peer signature scheme and key-exchange group.\n\
         # TYPE nanobpm_cluster_tls_links_total counter\n",
    );
    let links = stats.links.lock().unwrap_or_else(|e| e.into_inner());
    for ((dir, sec), n) in links.iter() {
        out.push_str(&format!(
            "nanobpm_cluster_tls_links_total{{direction=\"{}\",peer_signature=\"{}\",key_exchange=\"{}\"}} {n}\n",
            dir.as_str(),
            sec.peer_signature,
            sec.key_exchange
        ));
    }
    drop(links);
    out.push_str(&format!(
        "# HELP nanobpm_cluster_tls_leaf_over_cap_signatures_total Handshake signatures made by a files-mode node certificate past its signature cap (auto mode rotates instead).\n\
         # TYPE nanobpm_cluster_tls_leaf_over_cap_signatures_total counter\n\
         nanobpm_cluster_tls_leaf_over_cap_signatures_total {}\n\
         # HELP nanobpm_cluster_tls_leaf_rotations_total Auto-mode leaves replaced in memory because they reached their handshake signature cap.\n\
         # TYPE nanobpm_cluster_tls_leaf_rotations_total counter\n\
         nanobpm_cluster_tls_leaf_rotations_total {}\n\
         # HELP nanobpm_cluster_tls_refused_total /cluster connections refused before the TLS handshake.\n\
         # TYPE nanobpm_cluster_tls_refused_total counter\n\
         nanobpm_cluster_tls_refused_total{{reason=\"non_peer\"}} {}\n\
         nanobpm_cluster_tls_refused_total{{reason=\"rate_limited\"}} {}\n\
         nanobpm_cluster_tls_refused_total{{reason=\"global_rate_limited\"}} {}\n",
        stats.leaf_over_cap_signatures.load(Ordering::Relaxed),
        stats.leaf_rotations.load(Ordering::Relaxed),
        stats.refused_non_peer.load(Ordering::Relaxed),
        stats.refused_rate_limited.load(Ordering::Relaxed),
        stats.refused_global_rate_limited.load(Ordering::Relaxed),
    ));
    out
}

// ---------------------------------------------------------------------------
// Admission.
// ---------------------------------------------------------------------------

/// Turns the peer-address filter off (`off`); on by default when peers are
/// configured.
pub const PEER_FILTER_ENV: &str = "NANOBPMN_CLUSTER_PEER_FILTER";
/// Extra source IPs allowed on the internal listener (comma separated), e.g.
/// a standalone console or a load balancer health check.
pub const ALLOWED_SOURCES_ENV: &str = "NANOBPMN_CLUSTER_ALLOWED_SOURCES";
/// Overrides the per-source handshake rate: `<per-second>/<burst>`, e.g.
/// `20/100`.
pub const HANDSHAKE_RATE_ENV: &str = "NANOBPMN_CLUSTER_HANDSHAKE_RATE";
/// Default sustained handshakes per second per source address. Peers make a
/// handful per reconnect or console probe; a side-channel attack needs many
/// thousands of signatures.
pub const DEFAULT_HANDSHAKE_RATE: u64 = 20;
/// Default handshake burst per source address.
pub const DEFAULT_HANDSHAKE_BURST: u64 = 100;
/// How long resolved peer host names are trusted before an unknown source
/// triggers a re-resolve.
const RESOLVE_TTL: Duration = Duration::from_secs(10);
/// Per-host DNS lookup deadline during admission; well under the handshake deadline.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
/// Bound on tracked source addresses; idle (full) buckets are pruned past it.
const MAX_TRACKED_SOURCES: usize = 4096;
/// Sustained handshakes per second shared by every source that arrives while
/// the per-source table is full of partly drained buckets.
pub const OVERFLOW_HANDSHAKE_RATE: u64 = 20;
/// Burst of the shared overflow bucket.
pub const OVERFLOW_HANDSHAKE_BURST: u64 = 100;
/// Overrides the node-wide inbound handshake ceiling across every source:
/// `<per-second>/<burst>`, e.g. `50/250` (issue #2746).
pub const GLOBAL_HANDSHAKE_RATE_ENV: &str = "NANOBPMN_CLUSTER_HANDSHAKE_GLOBAL_RATE";
/// Default node-wide sustained inbound handshakes per second. A real cluster
/// has a handful of peers that reconnect rarely; even a partition heal of a
/// large cluster plus console probes stays far below this, while it bounds
/// what a distributed flood can make this node sign to a few thousand
/// signatures a minute (and auto mode rotates the leaf every cap anyway).
pub const DEFAULT_GLOBAL_HANDSHAKE_RATE: u64 = 50;
/// Default node-wide inbound handshake burst.
pub const DEFAULT_GLOBAL_HANDSHAKE_BURST: u64 = 250;
/// Minimum interval between two "handshake rate exceeded" warnings; the
/// refusals in between are counted and reported with the next one.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Why a connection was refused before its handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The source is not a configured peer.
    NonPeer,
    /// The source exceeded its handshake rate.
    RateLimited,
    /// The node-wide handshake ceiling was exceeded.
    GlobalRateLimited,
}

#[derive(Debug)]
struct PeerSet {
    hosts: Vec<(String, u16)>,
    extra: Vec<IpAddr>,
    /// Per-host resolved addresses (indexed like `hosts`) and when they were
    /// last refreshed.
    resolved: RwLock<(Vec<Vec<IpAddr>>, Option<Instant>)>,
    /// Single-flight guard for refreshes: concurrent admissions on a stale
    /// cache wait for one refresh instead of each resolving every peer, so
    /// unauthenticated connection bursts cannot amplify DNS work.
    refresh: tokio::sync::Mutex<()>,
}

/// The handshake admission gate for the internal (`/cluster`) listener.
#[derive(Debug)]
pub struct Admission {
    peers: Option<PeerSet>,
    rate: u64,
    burst: u64,
    buckets: Mutex<Buckets>,
    overflow_rate: u64,
    overflow_burst: u64,
    global_rate: u64,
    global_burst: u64,
    warned: Mutex<std::collections::HashSet<IpAddr>>,
    refusal_log: Mutex<RefusalLog>,
}

/// State of the rate-limited "handshake rate exceeded" warning.
#[derive(Debug, Default)]
struct RefusalLog {
    last: Option<Instant>,
    suppressed: u64,
}

impl Default for Admission {
    fn default() -> Self {
        Self::rate_limit_only(DEFAULT_HANDSHAKE_RATE, DEFAULT_HANDSHAKE_BURST)
    }
}

/// Bound on non-peer sources warned about individually.
const MAX_WARNED_SOURCES: usize = 1024;

/// Token buckets (milli-tokens, last refill time) per source address, plus
/// one shared bucket for sources that cannot be tracked individually.
#[derive(Debug, Default)]
struct Buckets {
    per_source: HashMap<IpAddr, (u64, Instant)>,
    overflow: Option<(u64, Instant)>,
    /// The node-wide ceiling, taken only after the per-source bucket admits,
    /// so one flooding source exhausts its own bucket, not the ceiling.
    global: Option<(u64, Instant)>,
}

/// Takes one token from `slot` (a missing slot starts full) at `now`.
fn take_from(slot: &mut Option<(u64, Instant)>, now: Instant, rate: u64, burst: u64) -> bool {
    let full = burst.saturating_mul(1000);
    let (tokens, at) = slot.unwrap_or((full, now));
    let elapsed = u64::try_from(now.saturating_duration_since(at).as_millis()).unwrap_or(u64::MAX);
    let (admit, after) = kernel::admit_handshake(tokens, elapsed, rate, burst);
    // Advance the timestamp only by the whole milliseconds credited, so
    // sub-millisecond remainders accumulate across rapid attempts instead
    // of being discarded (which would stop refill under sustained load).
    // A full bucket credits nothing more, so it restarts from `now`.
    let next_at = if kernel::refill(tokens, elapsed, rate, burst) >= full {
        now
    } else {
        at.checked_add(Duration::from_millis(elapsed))
            .unwrap_or(now)
    };
    *slot = Some((after, next_at));
    admit
}

static INSTALLED: OnceLock<Arc<Admission>> = OnceLock::new();

/// Installs the process-wide admission gate (once, at boot).
pub fn install_admission(admission: Admission) -> bool {
    INSTALLED.set(Arc::new(admission)).is_ok()
}

impl Admission {
    /// The installed gate, or a rate-limit-only default.
    pub fn effective() -> Arc<Self> {
        Arc::clone(INSTALLED.get_or_init(|| Arc::new(Self::default())))
    }

    /// Rate limiting only: every source address may handshake.
    pub fn rate_limit_only(rate: u64, burst: u64) -> Self {
        Self {
            peers: None,
            rate,
            burst,
            buckets: Mutex::new(Buckets::default()),
            overflow_rate: OVERFLOW_HANDSHAKE_RATE,
            overflow_burst: OVERFLOW_HANDSHAKE_BURST,
            global_rate: DEFAULT_GLOBAL_HANDSHAKE_RATE,
            global_burst: DEFAULT_GLOBAL_HANDSHAKE_BURST,
            warned: Mutex::new(Default::default()),
            refusal_log: Mutex::new(RefusalLog::default()),
        }
    }

    /// Sets the node-wide handshake ceiling (default
    /// [`DEFAULT_GLOBAL_HANDSHAKE_RATE`]/[`DEFAULT_GLOBAL_HANDSHAKE_BURST`]).
    pub fn with_global_rate(mut self, rate: u64, burst: u64) -> Self {
        self.global_rate = rate;
        self.global_burst = burst;
        self
    }

    /// Only the hosts of `peer_urls` (resolved, re-resolved on a miss) and
    /// `extra` may handshake, each within the rate limit.
    pub fn peers_only(peer_urls: &[String], extra: Vec<IpAddr>, rate: u64, burst: u64) -> Self {
        let hosts = peer_urls
            .iter()
            .filter_map(|u| host_port(u))
            .collect::<Vec<_>>();
        Self {
            peers: Some(PeerSet {
                hosts,
                extra: extra.into_iter().map(canonical).collect(),
                resolved: RwLock::new((Vec::new(), None)),
                refresh: tokio::sync::Mutex::new(()),
            }),
            rate,
            burst,
            buckets: Mutex::new(Buckets::default()),
            overflow_rate: OVERFLOW_HANDSHAKE_RATE,
            overflow_burst: OVERFLOW_HANDSHAKE_BURST,
            global_rate: DEFAULT_GLOBAL_HANDSHAKE_RATE,
            global_burst: DEFAULT_GLOBAL_HANDSHAKE_BURST,
            warned: Mutex::new(Default::default()),
            refusal_log: Mutex::new(RefusalLog::default()),
        }
    }

    /// The gate for a node whose topology lists `peer_urls`, configured by
    /// [`PEER_FILTER_ENV`] and [`ALLOWED_SOURCES_ENV`] through `lookup`.
    pub fn from_lookup(
        peer_urls: &[String],
        lookup: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let filter = lookup(PEER_FILTER_ENV)
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty());
        let on = match filter.as_deref() {
            None | Some("on") => true,
            Some("off") => false,
            Some(_) => return Err(format!("{PEER_FILTER_ENV} must be `on` or `off`")),
        };
        let mut extra = Vec::new();
        for item in lookup(ALLOWED_SOURCES_ENV)
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            extra
                .push(item.parse::<IpAddr>().map_err(|_| {
                    format!("{ALLOWED_SOURCES_ENV}: `{item}` is not an IP address")
                })?);
        }
        let (rate, burst) = parse_rate(
            &lookup,
            HANDSHAKE_RATE_ENV,
            (DEFAULT_HANDSHAKE_RATE, DEFAULT_HANDSHAKE_BURST),
        )?;
        let (global_rate, global_burst) = parse_rate(
            &lookup,
            GLOBAL_HANDSHAKE_RATE_ENV,
            (
                DEFAULT_GLOBAL_HANDSHAKE_RATE,
                DEFAULT_GLOBAL_HANDSHAKE_BURST,
            ),
        )?;
        let gate = if on && !peer_urls.is_empty() {
            Self::peers_only(peer_urls, extra, rate, burst)
        } else {
            Self::rate_limit_only(rate, burst)
        };
        Ok(gate.with_global_rate(global_rate, global_burst))
    }

    /// Decides whether `source` may start a TLS handshake. Counts refusals.
    pub async fn admit(&self, source: IpAddr) -> Result<(), Refusal> {
        let source = canonical(source);
        if let Some(peers) = &self.peers
            && !peers.contains(source).await
        {
            link_stats()
                .refused_non_peer
                .fetch_add(1, Ordering::Relaxed);
            let first = {
                let mut warned = self.warned.lock().unwrap_or_else(|e| e.into_inner());
                warned.len() < MAX_WARNED_SOURCES && warned.insert(source)
            };
            if first {
                tracing::warn!(
                    %source,
                    "cluster TLS: refused a connection from an address that is not a configured peer, before the handshake. If it is a standalone console or a health check, add it to {ALLOWED_SOURCES_ENV}"
                );
            }
            return Err(Refusal::NonPeer);
        }
        if let Err(refusal) = self.take_token(source, Instant::now()) {
            let counter = match refusal {
                Refusal::GlobalRateLimited => &link_stats().refused_global_rate_limited,
                _ => &link_stats().refused_rate_limited,
            };
            counter.fetch_add(1, Ordering::Relaxed);
            self.log_refusal(source, refusal, Instant::now());
            return Err(refusal);
        }
        Ok(())
    }

    /// Warns about a rate-limit refusal at most once per
    /// [`REFUSAL_LOG_INTERVAL`], reporting how many were suppressed since.
    /// Returns whether it logged (for tests).
    fn log_refusal(&self, source: IpAddr, refusal: Refusal, now: Instant) -> bool {
        let suppressed = {
            let mut log = self.refusal_log.lock().unwrap_or_else(|e| e.into_inner());
            let due = log
                .last
                .is_none_or(|at| now.saturating_duration_since(at) >= REFUSAL_LOG_INTERVAL);
            if !due {
                log.suppressed = log.suppressed.saturating_add(1);
                return false;
            }
            log.last = Some(now);
            std::mem::take(&mut log.suppressed)
        };
        let scope = match refusal {
            Refusal::GlobalRateLimited => "node-wide",
            _ => "per-source",
        };
        tracing::warn!(
            %source,
            scope,
            suppressed,
            "cluster TLS: refused a /cluster handshake before signing: {scope} handshake rate exceeded \
             ({HANDSHAKE_RATE_ENV} / {GLOBAL_HANDSHAKE_RATE_ENV})"
        );
        true
    }

    /// Takes one per-source token and then one node-wide token.
    fn take_token(&self, source: IpAddr, now: Instant) -> Result<(), Refusal> {
        let mut guard = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        let buckets = &mut *guard;
        if !self.take_source_token(buckets, source, now) {
            return Err(Refusal::RateLimited);
        }
        if !take_from(
            &mut buckets.global,
            now,
            self.global_rate,
            self.global_burst,
        ) {
            return Err(Refusal::GlobalRateLimited);
        }
        Ok(())
    }

    fn take_source_token(&self, buckets: &mut Buckets, source: IpAddr, now: Instant) -> bool {
        let (rate, burst) = (self.rate, self.burst);
        let full = burst.saturating_mul(1000);
        if buckets.per_source.len() >= MAX_TRACKED_SOURCES
            && !buckets.per_source.contains_key(&source)
        {
            // Only buckets refilled to `burst` may go: they are equivalent to a
            // fresh one. An exhausted or partly drained bucket must survive, or a
            // client cycling source addresses would earn fresh bursts.
            buckets.per_source.retain(|_, (tokens, at)| {
                let elapsed = now.saturating_duration_since(*at).as_millis();
                let elapsed = u64::try_from(elapsed).unwrap_or(u64::MAX);
                kernel::refill(*tokens, elapsed, rate, burst) < full
            });
            if buckets.per_source.len() >= MAX_TRACKED_SOURCES {
                // Nothing evictable: account the source in the shared overflow
                // bucket, so the total unauthenticated signing rate stays
                // bounded however many addresses there are.
                return take_from(
                    &mut buckets.overflow,
                    now,
                    self.overflow_rate,
                    self.overflow_burst,
                );
            }
        }
        let mut slot = buckets.per_source.get(&source).copied();
        let admit = take_from(&mut slot, now, rate, burst);
        if let Some(entry) = slot {
            buckets.per_source.insert(source, entry);
        }
        admit
    }
}

/// Reads a `<per-second>/<burst>` rate from `name` (blank = `default`).
fn parse_rate(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &str,
    default: (u64, u64),
) -> Result<(u64, u64), String> {
    match lookup(name).filter(|v| !v.trim().is_empty()) {
        None => Ok(default),
        Some(v) => v
            .trim()
            .split_once('/')
            .and_then(|(r, b)| Some((r.trim().parse().ok()?, b.trim().parse().ok()?)))
            .filter(|(r, b): &(u64, u64)| *r >= 1 && *b >= 1)
            .ok_or_else(|| format!("{name} must be `<per-second>/<burst>`, both >= 1")),
    }
}

impl PeerSet {
    /// The cached verdict for `ip`, or `None` when the cache is stale.
    fn cached(&self, ip: IpAddr) -> Option<bool> {
        let r = self.resolved.read().unwrap_or_else(|e| e.into_inner());
        r.1.is_some_and(|at| at.elapsed() < RESOLVE_TTL)
            .then(|| r.0.iter().any(|ips| ips.contains(&ip)))
    }

    async fn contains(&self, ip: IpAddr) -> bool {
        if self.extra.contains(&ip) {
            return true;
        }
        // A stale cache decides nothing: a peer's old address must not stay
        // admitted after its DNS record moves.
        if let Some(known) = self.cached(ip) {
            return known;
        }
        // A literal-IP peer needs no lookup: decide it without waiting on DNS.
        if self
            .hosts
            .iter()
            .any(|(h, _)| h.parse::<IpAddr>().is_ok_and(|a| canonical(a) == ip))
        {
            return true;
        }
        // Single flight: whoever waited on another refresh reuses its result.
        let _refresh = self.refresh.lock().await;
        if let Some(known) = self.cached(ip) {
            return known;
        }
        // Resolve every host concurrently, each under its own deadline, so one
        // stalled lookup cannot hold admission past the handshake deadline.
        let mut set = tokio::task::JoinSet::new();
        for (i, (host, port)) in self.hosts.iter().enumerate() {
            let (host, port) = (host.clone(), *port);
            set.spawn(async move {
                let addrs =
                    tokio::time::timeout(LOOKUP_TIMEOUT, tokio::net::lookup_host((host, port)))
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .map(|a| a.map(|a| canonical(a.ip())).collect::<Vec<_>>());
                (i, addrs)
            });
        }
        let mut fresh_ips = vec![None; self.hosts.len()];
        while let Some(res) = set.join_next().await {
            if let Ok((i, addrs)) = res
                && let Some(slot) = fresh_ips.get_mut(i)
            {
                *slot = addrs;
            }
        }
        let mut r = self.resolved.write().unwrap_or_else(|e| e.into_inner());
        let ips = merge_resolved(std::mem::take(&mut r.0), fresh_ips);
        let hit = ips.iter().any(|h| h.contains(&ip));
        *r = (ips, Some(Instant::now()));
        hit
    }
}

/// Merges a refresh into the per-host cache: a host whose lookup failed
/// (`None`) keeps its previous addresses, so a resolver blip does not reject
/// every DNS-named peer for a whole TTL; a successful lookup replaces them.
fn merge_resolved(old: Vec<Vec<IpAddr>>, fresh: Vec<Option<Vec<IpAddr>>>) -> Vec<Vec<IpAddr>> {
    let mut old = old.into_iter();
    fresh
        .into_iter()
        .map(|f| {
            let prev = old.next().unwrap_or_default();
            f.unwrap_or(prev)
        })
        .collect()
}

/// IPv4-mapped IPv6 sources compare as IPv4.
fn canonical(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
        IpAddr::V4(_) => ip,
    }
}

/// `(host, port)` of a peer base URL (`http://h:p`, `https://[::1]:p`, …).
fn host_port(url: &str) -> Option<(String, u16)> {
    // Bare `host:port` peers are accepted too, as the dialler does.
    let (scheme, rest) = url.split_once("://").unwrap_or(("http", url));
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit('@').next()?;
    let default = if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("wss") {
        443
    } else {
        80
    };
    if let Some(v6) = authority.strip_prefix('[') {
        let (host, tail) = v6.split_once(']')?;
        let port = tail
            .strip_prefix(':')
            .map_or(Some(default), |p| p.parse().ok())?;
        return Some((host.to_string(), port));
    }
    match authority.rsplit_once(':') {
        Some((h, p)) => Some((h.to_string(), p.parse().ok()?)),
        None if authority.is_empty() => None,
        None => Some((authority.to_string(), default)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One per-source token only (the node-wide ceiling is tested apart).
    fn src(filter: &Admission, ip: IpAddr, now: Instant) -> bool {
        let mut b = filter.buckets.lock().unwrap_or_else(|e| e.into_inner());
        filter.take_source_token(&mut b, ip, now)
    }

    /// #2746: a flood from one source exhausts only its own bucket; a
    /// legitimate peer from another source is still admitted.
    #[tokio::test]
    async fn a_flood_from_one_source_does_not_starve_another() {
        let gate = Admission::rate_limit_only(0, 5).with_global_rate(0, 50);
        let flooder: IpAddr = "10.0.0.66".parse().unwrap();
        let peer: IpAddr = "10.0.0.2".parse().unwrap();
        let mut admitted = 0;
        for _ in 0..1000 {
            admitted += usize::from(gate.admit(flooder).await.is_ok());
        }
        assert_eq!(admitted, 5, "the flooder gets its burst only");
        assert_eq!(gate.admit(peer).await, Ok(()));
    }

    /// #2900: one source floods handshakes while real peers reconnect. The
    /// flood exhausts only its own bucket (every refusal is per-source, never
    /// the node-wide ceiling), so each peer's reconnects are all admitted.
    #[tokio::test]
    async fn a_single_source_flood_does_not_block_reconnecting_peers() {
        // Default node-wide ceiling; a small per-source burst, no refill.
        let gate = Admission::rate_limit_only(0, 5);
        let flooder: IpAddr = "10.0.1.66".parse().unwrap();
        let mut flood_admitted = 0;
        let mut peers_admitted = 0;
        for round in 0..5 {
            for _ in 0..200 {
                match gate.admit(flooder).await {
                    Ok(()) => flood_admitted += 1,
                    Err(r) => assert_eq!(r, Refusal::RateLimited, "round {round}"),
                }
            }
            for peer in 0..10u8 {
                assert_eq!(
                    gate.admit(v4(peer)).await,
                    Ok(()),
                    "peer {peer} round {round}"
                );
                peers_admitted += 1;
            }
        }
        assert_eq!(flood_admitted, 5, "the flooder gets its burst only");
        assert_eq!(peers_admitted, 50);
        assert!(
            flood_admitted + peers_admitted < DEFAULT_GLOBAL_HANDSHAKE_BURST,
            "the ceiling was never reached"
        );
    }

    /// #2746: the node-wide ceiling bounds the handshakes of many sources
    /// together, after each one's own bucket admitted.
    #[tokio::test]
    async fn the_global_ceiling_bounds_all_sources_together() {
        let gate = Admission::rate_limit_only(0, 5).with_global_rate(0, 7);
        let mut admitted = 0;
        let mut global = 0;
        for i in 0..20u8 {
            match gate.admit(v4(i)).await {
                Ok(()) => admitted += 1,
                Err(Refusal::GlobalRateLimited) => global += 1,
                Err(r) => panic!("{r:?}"),
            }
        }
        assert_eq!((admitted, global), (7, 13));
    }

    /// #2746: a partition heal makes every peer reconnect at once, each with a
    /// few retries; the defaults admit all of them on the first round.
    #[tokio::test]
    async fn defaults_admit_a_partition_heal_reconnect_storm() {
        let gate = Admission::from_lookup(&[], |_| None).unwrap();
        // 15 peers, each dialling 5 times (links in both directions, probes).
        for _ in 0..5 {
            for peer in 0..15u8 {
                assert_eq!(gate.admit(v4(peer)).await, Ok(()), "peer {peer}");
            }
        }
    }

    #[test]
    fn refusal_warnings_are_rate_limited() {
        let gate = Admission::default();
        let ip = v4(1);
        let t0 = Instant::now();
        assert!(gate.log_refusal(ip, Refusal::RateLimited, t0));
        assert!(!gate.log_refusal(ip, Refusal::RateLimited, t0 + Duration::from_secs(1)));
        assert!(!gate.log_refusal(ip, Refusal::GlobalRateLimited, t0 + Duration::from_secs(9)));
        assert!(gate.log_refusal(ip, Refusal::RateLimited, t0 + REFUSAL_LOG_INTERVAL));
        assert_eq!(
            gate.refusal_log.lock().unwrap().suppressed,
            0,
            "the suppressed count is reported and reset"
        );
    }

    fn v4(a: u8) -> IpAddr {
        IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, a))
    }

    #[test]
    fn failed_lookup_keeps_previous_addresses() {
        let merged = merge_resolved(
            vec![vec![v4(1)], vec![v4(2)]],
            vec![None, Some(vec![v4(3)])],
        );
        assert_eq!(merged, vec![vec![v4(1)], vec![v4(3)]]);
    }

    #[test]
    fn first_failed_lookup_yields_empty() {
        assert_eq!(
            merge_resolved(Vec::new(), vec![None]),
            vec![Vec::<IpAddr>::new()]
        );
    }

    #[tokio::test]
    async fn concurrent_stale_lookups_coalesce_into_one_refresh() {
        let set = std::sync::Arc::new(PeerSet {
            // Unresolvable: a lookup of its own would reject the address.
            hosts: vec![("peer.invalid".into(), 1)],
            extra: Vec::new(),
            resolved: RwLock::new((Vec::new(), None)),
            refresh: tokio::sync::Mutex::new(()),
        });
        // An in-flight refresh holds the single-flight guard…
        let guard = set.refresh.lock().await;
        let waiter = tokio::spawn({
            let set = set.clone();
            async move { set.contains(v4(7)).await }
        });
        tokio::task::yield_now().await;
        // …and publishes its result before releasing it.
        *set.resolved.write().unwrap() = (vec![vec![v4(7)]], Some(Instant::now()));
        drop(guard);
        // The waiter reuses that refresh rather than resolving again.
        assert!(waiter.await.unwrap());
    }

    #[tokio::test]
    async fn stale_cache_re_resolves_and_drops_moved_address() {
        let set = PeerSet {
            hosts: vec![("127.0.0.1".into(), 1)],
            extra: Vec::new(),
            resolved: RwLock::new((
                vec![vec![v4(9)]],
                Instant::now().checked_sub(RESOLVE_TTL * 2),
            )),
            refresh: tokio::sync::Mutex::new(()),
        };
        // The stale entry no longer admits the old address…
        assert!(!set.contains(v4(9)).await);
        // …and the refreshed one admits the current address.
        assert!(
            set.contains(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST))
                .await
        );
    }

    #[test]
    fn tracked_sources_stay_bounded_within_refill_window() {
        let filter = Admission::rate_limit_only(20, 100);
        let now = Instant::now();
        for i in 0..(MAX_TRACKED_SOURCES as u32 + 500) {
            let ip = IpAddr::V6(std::net::Ipv6Addr::from(u128::from(i) + 1));
            // Drain each bucket a little so none is refilled to `burst`;
            // past the bound, sources share the overflow bucket.
            src(&filter, ip, now);
        }
        let len = filter
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .per_source
            .len();
        assert!(len <= MAX_TRACKED_SOURCES, "tracked {len} sources");
    }

    fn nth_ip(i: u32) -> IpAddr {
        IpAddr::V6(std::net::Ipv6Addr::from(u128::from(i) + 1))
    }

    #[test]
    fn cycling_sources_cannot_exceed_burst_plus_overflow() {
        // Rate 0: no refill, so the bound is exact and clock-independent.
        let mut filter = Admission::rate_limit_only(0, 3);
        filter.overflow_rate = 0;
        filter.overflow_burst = 7;
        let now = Instant::now();
        let mut admitted = 0u64;
        for _ in 0..3 {
            for i in 0..5000 {
                for _ in 0..5 {
                    admitted += u64::from(src(&filter, nth_ip(i), now));
                }
            }
        }
        assert_eq!(admitted, MAX_TRACKED_SOURCES as u64 * 3 + 7);
    }

    #[test]
    fn exhausted_source_stays_limited_after_table_fills() {
        let mut filter = Admission::rate_limit_only(0, 2);
        filter.overflow_rate = 0;
        filter.overflow_burst = 1;
        let now = Instant::now();
        let victim = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        assert!(src(&filter, victim, now));
        assert!(src(&filter, victim, now));
        assert!(!src(&filter, victim, now));
        for i in 0..(MAX_TRACKED_SOURCES as u32 + 100) {
            src(&filter, nth_ip(i), now);
        }
        assert!(!src(&filter, victim, now), "exhausted bucket was evicted");
        let len = filter
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .per_source
            .len();
        assert_eq!(len, MAX_TRACKED_SOURCES);
    }

    #[test]
    fn sub_millisecond_attempts_still_refill() {
        // 1 token/s, burst 1: drain, then hammer every 500 µs for 1.5 s.
        let filter = Admission::rate_limit_only(1, 1);
        let ip = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let t0 = Instant::now();
        assert!(src(&filter, ip, t0));
        let admitted = (1..=3000u64)
            .filter(|k| src(&filter, ip, t0 + Duration::from_micros(500 * k)))
            .count();
        assert_eq!(
            admitted, 1,
            "the bucket must refill under sustained sub-ms traffic"
        );
    }

    #[tokio::test]
    async fn ipv4_mapped_allowed_source_matches() {
        let filter =
            Admission::peers_only(&[], vec!["::ffff:192.0.2.7".parse().unwrap()], 1000, 1000);
        assert!(filter.admit("192.0.2.7".parse().unwrap()).await.is_ok());
        assert!(
            filter
                .admit("::ffff:192.0.2.7".parse().unwrap())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn literal_ip_peer_is_admitted_without_waiting_on_dns() {
        let filter = Admission::peers_only(
            &[
                "http://stalled.invalid:8080".to_string(),
                "http://192.0.2.9:8080".to_string(),
            ],
            vec![],
            1000,
            1000,
        );
        let admitted = tokio::time::timeout(
            Duration::from_millis(50),
            filter.admit("192.0.2.9".parse().unwrap()),
        )
        .await;
        assert!(matches!(admitted, Ok(Ok(()))));
    }

    #[test]
    fn refilled_buckets_are_pruned_wholesale() {
        let filter = Admission::rate_limit_only(20, 100);
        let t0 = Instant::now();
        for i in 0..MAX_TRACKED_SOURCES as u32 {
            let ip = IpAddr::V6(std::net::Ipv6Addr::from(u128::from(i) + 1));
            assert!(src(&filter, ip, t0));
        }
        // Long after every bucket refilled, one new source prunes them all.
        let later = t0 + Duration::from_secs(3600);
        assert!(src(
            &filter,
            IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            later
        ));
        let len = filter
            .buckets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .per_source
            .len();
        assert_eq!(len, 1, "idle refilled buckets must be pruned");
    }

    #[test]
    fn host_port_parsing() {
        assert_eq!(
            host_port("http://10.0.0.1:8080"),
            Some(("10.0.0.1".into(), 8080))
        );
        assert_eq!(
            host_port("https://node-a.example/x"),
            Some(("node-a.example".into(), 443))
        );
        assert_eq!(host_port("http://[::1]:9"), Some(("::1".into(), 9)));
        assert_eq!(host_port("10.0.0.2:8080"), Some(("10.0.0.2".into(), 8080)));
        assert_eq!(host_port("node-b"), Some(("node-b".into(), 80)));
        assert_eq!(host_port("[::1]:7"), Some(("::1".into(), 7)));
        assert_eq!(host_port("http://"), None);
        assert_eq!(host_port("10.0.0.1:notaport"), None);
    }

    #[tokio::test]
    async fn non_peer_is_refused_and_peer_admitted() {
        let gate = Admission::peers_only(
            &["http://10.9.9.9:8080".to_string()],
            vec!["192.0.2.7".parse().unwrap()],
            100,
            100,
        );
        assert_eq!(
            gate.admit("127.0.0.1".parse().unwrap()).await,
            Err(Refusal::NonPeer)
        );
        assert_eq!(gate.admit("10.9.9.9".parse().unwrap()).await, Ok(()));
        assert_eq!(gate.admit("::ffff:10.9.9.9".parse().unwrap()).await, Ok(()));
        assert_eq!(gate.admit("192.0.2.7".parse().unwrap()).await, Ok(()));
    }

    #[tokio::test]
    async fn per_source_rate_limit() {
        // rate 0: no refill is possible, so the burst alone decides and the
        // outcome cannot depend on wall-clock time elapsed between admits.
        let gate = Admission::rate_limit_only(0, 3);
        let a: IpAddr = "10.0.0.1".parse().unwrap();
        let b: IpAddr = "10.0.0.2".parse().unwrap();
        for _ in 0..3 {
            assert_eq!(gate.admit(a).await, Ok(()));
        }
        assert_eq!(gate.admit(a).await, Err(Refusal::RateLimited));
        // Another source has its own bucket.
        assert_eq!(gate.admit(b).await, Ok(()));
    }

    #[test]
    fn env_configuration() {
        let peers = vec!["http://10.0.0.1:8080".to_string()];
        let none = |_: &str| None;
        assert!(
            Admission::from_lookup(&peers, none)
                .unwrap()
                .peers
                .is_some()
        );
        let off = |n: &str| (n == PEER_FILTER_ENV).then(|| "off".to_string());
        assert!(Admission::from_lookup(&peers, off).unwrap().peers.is_none());
        assert!(Admission::from_lookup(&[], none).unwrap().peers.is_none());
        let bad = |n: &str| (n == ALLOWED_SOURCES_ENV).then(|| "nope".to_string());
        assert!(Admission::from_lookup(&peers, bad).is_err());
        let bad = |n: &str| (n == PEER_FILTER_ENV).then(|| "maybe".to_string());
        assert!(Admission::from_lookup(&peers, bad).is_err());
        let rate = |n: &str| (n == HANDSHAKE_RATE_ENV).then(|| "3/7".to_string());
        let gate = Admission::from_lookup(&peers, rate).unwrap();
        assert_eq!((gate.rate, gate.burst), (3, 7));
        assert_eq!(
            (gate.global_rate, gate.global_burst),
            (
                DEFAULT_GLOBAL_HANDSHAKE_RATE,
                DEFAULT_GLOBAL_HANDSHAKE_BURST
            )
        );
        let global = |n: &str| (n == GLOBAL_HANDSHAKE_RATE_ENV).then(|| "9/11".to_string());
        let gate = Admission::from_lookup(&peers, global).unwrap();
        assert_eq!((gate.global_rate, gate.global_burst), (9, 11));
        for env in [HANDSHAKE_RATE_ENV, GLOBAL_HANDSHAKE_RATE_ENV] {
            for bad in ["3", "0/7", "3/0", "x/y"] {
                let l = |n: &str| (n == env).then(|| bad.to_string());
                assert!(Admission::from_lookup(&peers, l).is_err(), "{env}={bad}");
            }
        }
    }
}
