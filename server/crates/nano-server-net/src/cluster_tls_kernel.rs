//! Pure decision kernels for cluster mTLS (issue #2575, AGENTS.md "Write
//! Provable Code").
//!
//! The collectors in [`crate::cluster_tls`] and [`crate::cluster_ca`] read the
//! environment, the config file, PEM files and the clock; every *decision* they
//! act on is made here, on plain inputs: which transport mode a node runs, whether
//! an HKDF output is a valid P-384 scalar, whether a certificate is expired or
//! about to expire, and what a key's curve means for startup. No I/O, no clock,
//! no allocation, no panics; loops are explicit and bounded. The Kani harnesses
//! at the bottom prove totality and the safety properties.

/// The transport mode an operator asked for, from `[cluster.mtls] mode` or
/// `NANOBPMN_CLUSTER_TLS` (`Unset` when neither says).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestedMode {
    Unset,
    Auto,
    Files,
    Off,
}

/// What the node actually runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeDecision {
    /// No cluster TLS: a single node with nothing configured (unchanged).
    Plaintext,
    /// The explicit plaintext escape hatch on a multi-node cluster (loud warning).
    Off,
    /// Option A: operator-supplied PEM files.
    Files,
    /// Option B: CA derived from the cluster secret, leaf minted in memory.
    Auto,
    /// A configuration that must refuse to start (fail closed).
    Refuse(ModeError),
}

/// Why a mode configuration refuses to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeError {
    /// A certificate without its key, or the reverse.
    IncompleteIdentity,
    /// A CA was configured without a certificate and key.
    CaWithoutIdentity,
    /// `mode = files` without any certificate files.
    FilesWithoutMaterial,
    /// `mode = auto` together with certificate files: ambiguous, refuse.
    AutoWithFiles,
    /// Auto mode on a multi-node cluster without a cluster secret to derive from.
    AutoWithoutSecret,
}

/// The inputs to [`select_mode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModeInputs {
    pub requested: RequestedMode,
    pub cert: bool,
    pub key: bool,
    pub ca: bool,
    /// The topology names more than one node.
    pub has_peers: bool,
    /// A cluster secret is configured.
    pub has_secret: bool,
}

/// Chooses the cluster transport mode.
///
/// * `off` always wins (the explicit escape hatch).
/// * Certificate files select `files` unless `auto` was asked for explicitly,
///   which is ambiguous and refuses. Files are all-or-nothing per role: a
///   certificate needs its key, and a CA needs both.
/// * With no files, a node with peers runs `auto` (the default); a single
///   node stays plaintext, exactly as before.
pub fn select_mode(i: ModeInputs) -> ModeDecision {
    if i.requested == RequestedMode::Off {
        return ModeDecision::Off;
    }
    let any_file = i.cert || i.key || i.ca;
    if any_file {
        if i.requested == RequestedMode::Auto {
            return ModeDecision::Refuse(ModeError::AutoWithFiles);
        }
        if i.cert != i.key {
            return ModeDecision::Refuse(ModeError::IncompleteIdentity);
        }
        if !i.cert {
            return ModeDecision::Refuse(ModeError::CaWithoutIdentity);
        }
        return ModeDecision::Files;
    }
    if i.requested == RequestedMode::Files {
        return ModeDecision::Refuse(ModeError::FilesWithoutMaterial);
    }
    if !i.has_peers {
        return ModeDecision::Plaintext;
    }
    if !i.has_secret {
        return ModeDecision::Refuse(ModeError::AutoWithoutSecret);
    }
    ModeDecision::Auto
}

/// The byte length of a P-384 scalar.
pub const P384_SCALAR_LEN: usize = 48;

/// The order `n` of the P-384 group, big-endian (SEC 2, section 2.5.1).
pub const P384_ORDER: [u8; P384_SCALAR_LEN] = [
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
    0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xc7, 0x63, 0x4d, 0x81, 0xf4, 0x37, 0x2d, 0xdf,
    0x58, 0x1a, 0x0d, 0xb2, 0x48, 0xb0, 0xa7, 0x7a, 0xec, 0xec, 0x19, 0x6a, 0xcc, 0xc5, 0x29, 0x73,
];

/// Whether `candidate` (big-endian) is a valid P-384 private scalar, that is
/// `1 <= candidate < n`. The derivation rejection-samples HKDF output through
/// this check, so a derived key is always valid and the same on every node.
pub fn is_valid_p384_scalar(candidate: &[u8; P384_SCALAR_LEN]) -> bool {
    let mut nonzero = false;
    let mut i = 0;
    while i < P384_SCALAR_LEN {
        if candidate[i] != 0 {
            nonzero = true;
        }
        i += 1;
    }
    if !nonzero {
        return false;
    }
    // Big-endian lexicographic compare: the first differing byte decides.
    let mut j = 0;
    while j < P384_SCALAR_LEN {
        let (c, n) = (candidate[j], P384_ORDER[j]);
        if c < n {
            return true;
        }
        if c > n {
            return false;
        }
        j += 1;
    }
    // Equal to n: not a valid scalar.
    false
}

/// How close a certificate is to its `notAfter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpiryClass {
    Valid,
    /// Within the warning window of expiry: log a warning.
    ExpiresSoon,
    /// Already expired (or not yet valid): refuse to start.
    Expired,
}

/// The warning window before expiry: 30 days.
pub const EXPIRY_WARN_SECS: i64 = 30 * 24 * 60 * 60;

/// Classifies a certificate valid over `[not_before, not_after]` at `now`
/// (all Unix seconds). Saturating arithmetic: total for every input.
pub fn classify_expiry(now: i64, not_before: i64, not_after: i64, warn_secs: i64) -> ExpiryClass {
    if now > not_after || now < not_before {
        return ExpiryClass::Expired;
    }
    if not_after.saturating_sub(now) <= warn_secs {
        return ExpiryClass::ExpiresSoon;
    }
    ExpiryClass::Valid
}

/// The curve (or key family) of a certificate's public key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyCurve {
    P256,
    P384,
    /// RSA, Ed25519, P-521 and anything else: not restricted by this policy.
    Other,
}

/// What startup does with a key, per the "No P-256" rule of issue #2575.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurvePolicy {
    Accept,
    /// Start, but log a warning.
    Warn,
    /// Refuse to start.
    Refuse,
}

/// The cluster CA's key: P-256 refuses to start.
pub fn ca_curve_policy(curve: KeyCurve) -> CurvePolicy {
    match curve {
        KeyCurve::P256 => CurvePolicy::Refuse,
        KeyCurve::P384 | KeyCurve::Other => CurvePolicy::Accept,
    }
}

/// The node's own leaf key: P-256 warns.
pub fn leaf_curve_policy(curve: KeyCurve) -> CurvePolicy {
    match curve {
        KeyCurve::P256 => CurvePolicy::Warn,
        KeyCurve::P384 | KeyCurve::Other => CurvePolicy::Accept,
    }
}

/// Whether the auto-mode leaf must be re-issued: the accepted secret set
/// changed (a rotation of `[cluster.secret] file`), or the leaf has lived half
/// its lifetime. Rotating at half-life leaves the second half as slack for a
/// stalled rotation task, so a leaf never expires under a running node.
pub fn should_rotate(secrets_changed: bool, age_secs: u64, lifetime_secs: u64) -> bool {
    secrets_changed || age_secs >= lifetime_secs / 2
}

/// The signature algorithm of auto-mode and `cluster-tls` material (issue
/// #2454, #2745): ML-DSA-65 (FIPS 204, NIST category 3) by default, for a
/// post-quantum cluster; ECDSA P-384 (CNSA 1.0) for interop with a classical
/// peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SigAlg {
    #[default]
    MlDsa65,
    EcdsaP384,
}

/// The default signature algorithm: ML-DSA-65 (#2745). A node of the previous
/// release (default `ecdsa-p384`) trusts the ML-DSA-65 CA, so it verifies this
/// node; this node accepts the previous release's P-384 leaf only with
/// `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true` during a rolling upgrade, or with
/// `NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384`. A guard test pins the value so it
/// cannot change silently.
pub const DEFAULT_SIG_ALG: SigAlg = SigAlg::MlDsa65;

/// Parses `NANOBPMN_CLUSTER_TLS_SIG` / `cluster-tls --alg` (ASCII
/// case-insensitive, surrounding blanks ignored). `None` for anything else:
/// there is deliberately no P-256 spelling.
pub fn parse_sig_alg(v: &[u8]) -> Option<SigAlg> {
    let mut start = 0;
    let mut end = v.len();
    while start < end && v.get(start).is_some_and(|b| b.is_ascii_whitespace()) {
        start += 1;
    }
    while end > start && v.get(end - 1).is_some_and(|b| b.is_ascii_whitespace()) {
        end -= 1;
    }
    let t = v.get(start..end)?;
    if t.eq_ignore_ascii_case(b"mldsa65") || t.eq_ignore_ascii_case(b"ml-dsa-65") {
        return Some(SigAlg::MlDsa65);
    }
    if t.eq_ignore_ascii_case(b"ecdsa-p384") {
        return Some(SigAlg::EcdsaP384);
    }
    None
}

/// Whether a node signing with `node` trusts the auto-mode CA of algorithm
/// `ca` (issue #2454). An `mldsa65` node trusts only ML-DSA-65 CAs unless the
/// operator sets `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY` for a rolling upgrade:
/// trusting a P-384 CA alongside would leave a classical authentication path
/// and cancel the post-quantum claim. An `ecdsa-p384` node trusts both.
pub fn trusts_ca_alg(node: SigAlg, ca: SigAlg, trust_legacy: bool) -> bool {
    match (node, ca) {
        (SigAlg::MlDsa65, SigAlg::EcdsaP384) => trust_legacy,
        _ => true,
    }
}

/// Default cap on handshake signatures per auto-mode leaf key (issue #2454,
/// ePrint 2026/472): a leaf key is retired after this many signatures.
pub const DEFAULT_LEAF_MAX_SIGNATURES: u64 = 1_000;

/// Reserves one handshake signature on a leaf that has made `used` so far
/// under a cap of `cap`. Returns `true` when the current leaf may sign, and
/// `false` when it is exhausted and a fresh leaf must be issued first. A cap
/// of `0` is treated as `1`: a leaf always signs at least once.
pub fn may_sign(used: u64, cap: u64) -> bool {
    used < cap.max(1)
}

/// What one handshake does with the signature slot `index` it reserved on a
/// leaf (the leaf's signature counter before the reservation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafDecision {
    /// The slot is within the cap: sign with this leaf.
    Sign,
    /// The leaf is exhausted and this mode can mint leaves (auto mode, issue
    /// #2746): do not sign with it; issue a fresh leaf and reserve on that.
    Rotate,
    /// The leaf is exhausted and cannot be replaced (files mode, the operator
    /// holds the CA): sign anyway, count it and alert.
    SignOverCap,
}

/// Decides one handshake signature on a leaf whose counter read `index`
/// before this reservation, under a cap of `cap` (`0` is treated as `1`).
///
/// Each reservation takes a distinct `index` (an atomic fetch-add in the
/// collector), so with `can_rotate` a leaf signs exactly the indices
/// `0..cap`: **at most `cap` signatures per auto-mode leaf, whatever the
/// concurrency**. Concurrent handshakes only push the *counter* past the cap
/// (by at most the number of handshakes in flight); none of those excess
/// reservations signs with the exhausted leaf.
pub fn leaf_decision(index: u64, cap: u64, can_rotate: bool) -> LeafDecision {
    if may_sign(index, cap) {
        LeafDecision::Sign
    } else if can_rotate {
        LeafDecision::Rotate
    } else {
        LeafDecision::SignOverCap
    }
}

/// How many times one handshake may rotate an exhausted auto-mode leaf
/// before it gives up and fails (closed: no signature). Only reachable when
/// other handshakes exhaust every fresh leaf first, i.e. under a flood far
/// beyond the handshake rate limit with a tiny cap.
pub const MAX_ROTATION_ATTEMPTS: u32 = 8;

/// Whether a handshake that already rotated `attempts` times may try again.
pub fn may_retry_rotation(attempts: u32) -> bool {
    attempts < MAX_ROTATION_ATTEMPTS
}

/// A bucket's balance after `elapsed_ms` of refill, before any token is taken,
/// capped at `burst * 1000`.
pub fn refill(tokens: u64, elapsed_ms: u64, rate: u64, burst: u64) -> u64 {
    tokens
        .saturating_add(elapsed_ms.saturating_mul(rate))
        .min(burst.saturating_mul(1000))
}

/// Per-source handshake admission: a token bucket in milli-tokens.
/// `tokens` is the bucket after the last decision, `elapsed_ms` the time since
/// it, `rate` tokens per second and `burst` the bucket size (tokens). Returns
/// whether this handshake is admitted and the bucket after it. Saturating:
/// total for every input.
pub fn admit_handshake(tokens: u64, elapsed_ms: u64, rate: u64, burst: u64) -> (bool, u64) {
    let refilled = refill(tokens, elapsed_ms, rate, burst);
    if refilled >= 1000 {
        (true, refilled - 1000)
    } else {
        (false, refilled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODES: [RequestedMode; 4] = [
        RequestedMode::Unset,
        RequestedMode::Auto,
        RequestedMode::Files,
        RequestedMode::Off,
    ];

    fn all_inputs() -> Vec<ModeInputs> {
        let mut v = Vec::new();
        for requested in MODES {
            for bits in 0u8..32 {
                v.push(ModeInputs {
                    requested,
                    cert: bits & 1 != 0,
                    key: bits & 2 != 0,
                    ca: bits & 4 != 0,
                    has_peers: bits & 8 != 0,
                    has_secret: bits & 16 != 0,
                });
            }
        }
        v
    }

    /// Exhaustive over the whole input space: the safety properties the
    /// issue states, checked on every combination.
    #[test]
    fn mode_selection_properties_hold_exhaustively() {
        for i in all_inputs() {
            let d = select_mode(i);
            let any_file = i.cert || i.key || i.ca;
            // `off` always wins.
            if i.requested == RequestedMode::Off {
                assert_eq!(d, ModeDecision::Off, "{i:?}");
                continue;
            }
            // Never silently plaintext on a multi-node cluster.
            if i.has_peers {
                assert_ne!(d, ModeDecision::Plaintext, "{i:?}");
            }
            // Files only with a complete identity.
            if d == ModeDecision::Files {
                assert!(i.cert && i.key, "{i:?}");
            }
            // Auto only with a secret and without files.
            if d == ModeDecision::Auto {
                assert!(i.has_secret && !any_file && i.has_peers, "{i:?}");
            }
            // A partial identity never runs.
            if i.cert != i.key {
                assert!(matches!(d, ModeDecision::Refuse(_)), "{i:?}");
            }
        }
    }

    #[test]
    fn mode_selection_table() {
        let base = ModeInputs {
            requested: RequestedMode::Unset,
            cert: false,
            key: false,
            ca: false,
            has_peers: true,
            has_secret: true,
        };
        assert_eq!(select_mode(base), ModeDecision::Auto, "auto is the default");
        assert_eq!(
            select_mode(ModeInputs {
                has_peers: false,
                ..base
            }),
            ModeDecision::Plaintext,
            "a single node is unchanged"
        );
        let files = ModeInputs {
            cert: true,
            key: true,
            ca: true,
            ..base
        };
        assert_eq!(select_mode(files), ModeDecision::Files, "files auto-select");
        assert_eq!(
            select_mode(ModeInputs {
                requested: RequestedMode::Auto,
                ..files
            }),
            ModeDecision::Refuse(ModeError::AutoWithFiles)
        );
        assert_eq!(
            select_mode(ModeInputs {
                key: false,
                ..files
            }),
            ModeDecision::Refuse(ModeError::IncompleteIdentity)
        );
        assert_eq!(
            select_mode(ModeInputs {
                cert: false,
                key: false,
                ..files
            }),
            ModeDecision::Refuse(ModeError::CaWithoutIdentity)
        );
        assert_eq!(
            select_mode(ModeInputs {
                requested: RequestedMode::Files,
                ..base
            }),
            ModeDecision::Refuse(ModeError::FilesWithoutMaterial)
        );
        assert_eq!(
            select_mode(ModeInputs {
                has_secret: false,
                ..base
            }),
            ModeDecision::Refuse(ModeError::AutoWithoutSecret)
        );
        assert_eq!(
            select_mode(ModeInputs {
                requested: RequestedMode::Off,
                ..files
            }),
            ModeDecision::Off
        );
    }

    #[test]
    fn scalar_range_edges() {
        assert!(!is_valid_p384_scalar(&[0; 48]));
        let mut one = [0u8; 48];
        one[47] = 1;
        assert!(is_valid_p384_scalar(&one));
        assert!(!is_valid_p384_scalar(&P384_ORDER), "n itself");
        let mut n_minus_1 = P384_ORDER;
        n_minus_1[47] -= 1;
        assert!(is_valid_p384_scalar(&n_minus_1));
        assert!(!is_valid_p384_scalar(&[0xff; 48]));
    }

    #[test]
    fn expiry_classes() {
        let day = 86_400;
        assert_eq!(
            classify_expiry(0, -day, 100 * day, EXPIRY_WARN_SECS),
            ExpiryClass::Valid
        );
        assert_eq!(
            classify_expiry(0, -day, 30 * day, EXPIRY_WARN_SECS),
            ExpiryClass::ExpiresSoon
        );
        assert_eq!(
            classify_expiry(day, 0, day - 1, EXPIRY_WARN_SECS),
            ExpiryClass::Expired
        );
        assert_eq!(
            classify_expiry(0, day, 2 * day, EXPIRY_WARN_SECS),
            ExpiryClass::Expired
        );
        assert_eq!(
            classify_expiry(i64::MIN, i64::MIN, i64::MAX, EXPIRY_WARN_SECS),
            ExpiryClass::Valid
        );
    }

    #[test]
    fn rotation_at_half_life_or_secret_change() {
        let week = 7 * 86_400;
        assert!(!should_rotate(false, 0, week));
        assert!(!should_rotate(false, week / 2 - 1, week));
        assert!(should_rotate(false, week / 2, week));
        assert!(should_rotate(true, 0, week));
        assert!(should_rotate(false, u64::MAX, u64::MAX));
    }

    #[test]
    fn default_signature_algorithm_is_mldsa65() {
        assert_eq!(DEFAULT_SIG_ALG, SigAlg::MlDsa65);
        assert_eq!(SigAlg::default(), DEFAULT_SIG_ALG);
    }

    #[test]
    fn ca_trust_by_node_algorithm() {
        use SigAlg::{EcdsaP384 as E, MlDsa65 as M};
        for legacy in [false, true] {
            assert!(trusts_ca_alg(M, M, legacy));
            assert!(trusts_ca_alg(E, M, legacy));
            assert!(trusts_ca_alg(E, E, legacy));
        }
        assert!(!trusts_ca_alg(M, E, false));
        assert!(trusts_ca_alg(M, E, true));
    }

    #[test]
    fn sig_alg_parsing() {
        assert_eq!(parse_sig_alg(b"mldsa65"), Some(SigAlg::MlDsa65));
        assert_eq!(parse_sig_alg(b" ML-DSA-65 "), Some(SigAlg::MlDsa65));
        assert_eq!(parse_sig_alg(b"ECDSA-P384"), Some(SigAlg::EcdsaP384));
        for bad in [&b""[..], b"ecdsa-p256", b"p256", b"mldsa44", b"rsa"] {
            assert_eq!(parse_sig_alg(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn signature_cap() {
        assert!(may_sign(0, 1000));
        assert!(may_sign(999, 1000));
        assert!(!may_sign(1000, 1000));
        assert!(may_sign(0, 0) && !may_sign(1, 0));
        assert!(!may_sign(u64::MAX, u64::MAX));
    }

    #[test]
    fn leaf_decisions() {
        assert_eq!(leaf_decision(0, 3, true), LeafDecision::Sign);
        assert_eq!(leaf_decision(2, 3, true), LeafDecision::Sign);
        assert_eq!(leaf_decision(3, 3, true), LeafDecision::Rotate);
        assert_eq!(leaf_decision(3, 3, false), LeafDecision::SignOverCap);
        assert_eq!(leaf_decision(0, 0, true), LeafDecision::Sign);
        assert_eq!(leaf_decision(1, 0, true), LeafDecision::Rotate);
        assert_eq!(
            leaf_decision(u64::MAX, u64::MAX, true),
            LeafDecision::Rotate
        );
        assert!(may_retry_rotation(0));
        assert!(!may_retry_rotation(MAX_ROTATION_ATTEMPTS));
    }

    /// Exhaustive up to a bound: with rotation, the indices that sign on one
    /// leaf are exactly `0..max(cap, 1)`, so a leaf signs at most `cap` times
    /// however many reservations (concurrent handshakes) it receives.
    #[test]
    fn rotating_leaf_never_signs_past_cap() {
        for cap in 0u64..16 {
            for reservations in 0u64..48 {
                let signed = (0..reservations)
                    .filter(|i| leaf_decision(*i, cap, true) == LeafDecision::Sign)
                    .count() as u64;
                assert_eq!(signed, reservations.min(cap.max(1)), "cap {cap}");
            }
        }
    }

    #[test]
    fn token_bucket() {
        // A full bucket of 2 admits two, then refuses until refilled.
        let (a, t) = admit_handshake(2000, 0, 10, 2);
        assert!(a && t == 1000);
        let (a, t) = admit_handshake(t, 0, 10, 2);
        assert!(a && t == 0);
        let (a, t) = admit_handshake(t, 50, 10, 2);
        assert!(!a && t == 500);
        let (a, _) = admit_handshake(t, 50, 10, 2);
        assert!(a);
        // Refill never exceeds the burst.
        assert_eq!(admit_handshake(0, u64::MAX, u64::MAX, 2), (true, 1000));
    }

    #[test]
    fn burst_exhaustion_and_refill_are_time_explicit() {
        // With no elapsed time, a full bucket admits exactly `burst`, then refuses.
        let (rate, burst) = (4, 5);
        let mut tokens = burst * 1000;
        for _ in 0..burst {
            let (admit, after) = admit_handshake(tokens, 0, rate, burst);
            assert!(admit);
            tokens = after;
        }
        assert_eq!(tokens, 0);
        assert_eq!(admit_handshake(tokens, 0, rate, burst), (false, 0));
        // 500 ms at 4 tokens/s refills exactly 2 tokens: two admits, then refusal.
        assert_eq!(refill(tokens, 500, rate, burst), 2000);
        let (a1, t) = admit_handshake(tokens, 500, rate, burst);
        let (a2, t) = admit_handshake(t, 0, rate, burst);
        assert!(a1 && a2);
        assert_eq!(admit_handshake(t, 0, rate, burst), (false, 0));
    }

    #[test]
    fn curve_policies() {
        assert_eq!(ca_curve_policy(KeyCurve::P256), CurvePolicy::Refuse);
        assert_eq!(ca_curve_policy(KeyCurve::P384), CurvePolicy::Accept);
        assert_eq!(leaf_curve_policy(KeyCurve::P256), CurvePolicy::Warn);
        assert_eq!(leaf_curve_policy(KeyCurve::Other), CurvePolicy::Accept);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    fn any_mode() -> RequestedMode {
        match kani::any::<u8>() % 4 {
            0 => RequestedMode::Unset,
            1 => RequestedMode::Auto,
            2 => RequestedMode::Files,
            _ => RequestedMode::Off,
        }
    }

    /// Mode selection never runs a partial identity, never runs plaintext on
    /// a multi-node cluster unless `off` was asked for, and only runs auto
    /// with a secret.
    #[kani::proof]
    fn cluster_tls_select_mode_is_fail_closed() {
        let i = ModeInputs {
            requested: any_mode(),
            cert: kani::any(),
            key: kani::any(),
            ca: kani::any(),
            has_peers: kani::any(),
            has_secret: kani::any(),
        };
        let d = select_mode(i);
        if i.cert != i.key && i.requested != RequestedMode::Off {
            assert!(matches!(d, ModeDecision::Refuse(_)));
        }
        if i.has_peers && i.requested != RequestedMode::Off {
            assert!(d != ModeDecision::Plaintext && d != ModeDecision::Off);
        }
        if d == ModeDecision::Auto {
            assert!(i.has_secret);
        }
        kani::cover!(d == ModeDecision::Auto);
        kani::cover!(d == ModeDecision::Files);
    }

    /// A scalar the check accepts is non-zero and below the group order.
    #[kani::proof]
    #[kani::unwind(50)]
    fn cluster_tls_scalar_check_is_sound() {
        let c: [u8; P384_SCALAR_LEN] = kani::any();
        if is_valid_p384_scalar(&c) {
            assert!(c != [0u8; P384_SCALAR_LEN]);
            // Full big-endian `c < n`: the first differing byte decides.
            let mut i = 0;
            while i < P384_SCALAR_LEN && c[i] == P384_ORDER[i] {
                i += 1;
            }
            assert!(i < P384_SCALAR_LEN && c[i] < P384_ORDER[i]);
        }
        kani::cover!(is_valid_p384_scalar(&c));
    }

    /// The expiry classifier is total (no overflow) and never calls an
    /// out-of-window certificate valid.
    #[kani::proof]
    fn cluster_tls_expiry_is_total() {
        let (now, nb, na, w): (i64, i64, i64, i64) = kani::any();
        let c = classify_expiry(now, nb, na, w);
        if now > na || now < nb {
            assert!(c == ExpiryClass::Expired);
        }
        kani::cover!(c == ExpiryClass::ExpiresSoon);
    }

    /// A leaf never signs past its cap, and always may sign when unused.
    #[kani::proof]
    fn cluster_tls_signature_cap_is_sound() {
        let (used, cap): (u64, u64) = kani::any();
        let ok = may_sign(used, cap);
        if used >= cap.max(1) {
            assert!(!ok);
        }
        if used == 0 {
            assert!(ok);
        }
        kani::cover!(ok && used > 0);
    }

    /// Auto mode never signs with an exhausted leaf (it rotates), files mode
    /// never refuses (it alerts), and an unused leaf always signs.
    #[kani::proof]
    fn cluster_tls_leaf_decision_bounds_signatures() {
        let (index, cap, rotate): (u64, u64, bool) = kani::any();
        let d = leaf_decision(index, cap, rotate);
        if index >= cap.max(1) {
            assert!(d != LeafDecision::Sign);
            if rotate {
                assert!(d == LeafDecision::Rotate);
            } else {
                assert!(d == LeafDecision::SignOverCap);
            }
        } else {
            assert!(d == LeafDecision::Sign);
        }
        kani::cover!(d == LeafDecision::Rotate);
        kani::cover!(d == LeafDecision::SignOverCap);
    }

    /// An ML-DSA node never trusts a P-384 CA without the legacy flag.
    #[kani::proof]
    fn cluster_tls_pq_node_trusts_no_classical_ca_by_default() {
        let alg = |b: bool| {
            if b {
                SigAlg::MlDsa65
            } else {
                SigAlg::EcdsaP384
            }
        };
        let (n, c, legacy): (bool, bool, bool) = kani::any();
        let t = trusts_ca_alg(alg(n), alg(c), legacy);
        if n && !c && !legacy {
            assert!(!t);
        }
        if c {
            assert!(t);
        }
        kani::cover!(!t);
    }

    /// The token bucket is total, never exceeds its burst, and never admits
    /// from an empty bucket.
    #[kani::proof]
    fn cluster_tls_handshake_bucket_is_bounded() {
        let (t, e, r, b): (u64, u64, u64, u64) = kani::any();
        let (admit, after) = admit_handshake(t, e, r, b);
        assert!(after <= b.saturating_mul(1000));
        if t.saturating_add(e.saturating_mul(r))
            .min(b.saturating_mul(1000))
            < 1000
        {
            assert!(!admit);
        }
        kani::cover!(admit);
        kani::cover!(!admit);
    }
}
