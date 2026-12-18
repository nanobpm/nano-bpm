//! Certificate material for cluster mTLS (issues #2575, #2454): the auto-mode
//! CA derived from the cluster secret, in-memory leaf issuance, inspection of
//! operator supplied files (key type, validity), and the `cluster-tls init` /
//! `cluster-tls issue` tooling of option A.
//!
//! Every key this module generates is **ML-DSA-65** (FIPS 204, issue #2454;
//! the default since #2745) or **ECDSA P-384** (CNSA 1.0, for classical
//! peers).
//! There is no P-256 option anywhere (see the "No P-256" scope of #2575). The
//! decisions (scalar validity, expiry, curve policy, algorithm parsing,
//! signature cap) live in the pure [`crate::cluster_tls_kernel`]; this module
//! gathers the inputs and acts.
//!
//! ## Auto-mode derivation
//!
//! **ML-DSA-65 (`nanobpm/cluster-ca/mldsa65/v1`, the default).**
//! `prk = HKDF-Extract(SHA-384, salt = "nanobpm/cluster-ca/mldsa65/v1", ikm = secret)`,
//! `seed = HKDF-Expand(prk, "ca-key", 32)`, and the CA key pair is FIPS 204
//! `ML-DSA.KeyGen_internal(seed)` (aws-lc-rs `PqdsaKeyPair::from_seed`). Every
//! seed is a valid key, so no rejection sampling is needed.
//!
//! **ECDSA P-384 (`nanobpm/cluster-ca/v1`).**
//! `prk = HKDF-Extract(SHA-384, salt = "nanobpm/cluster-ca/v1", ikm = secret)`,
//! then `scalar = HKDF-Expand(prk, "ca-key" || counter, 48)` for
//! `counter = 0, 1, …` until the 48 bytes are a valid P-384 scalar
//! ([`crate::cluster_tls_kernel::is_valid_p384_scalar`]; a retry has
//! probability ~2⁻¹⁹⁰).
//!
//! Every node holding the same secret derives the same CA key pair and builds
//! a CA certificate with the same subject and key, so a leaf one node signs
//! verifies against the CA certificate another node built. Labels are
//! versioned: a change of scheme uses a new label, never a silent
//! reinterpretation of an existing one.
//!
//! ## The CA key never signs handshakes
//!
//! A derived CA key is held only inside [`Issuer`], which has no accessor for
//! its private key: it can sign leaf certificates and nothing else. Leaves get
//! a fresh, random key, and [`Issuer::issue_leaf`] refuses (defensively) to
//! return a leaf whose public key equals the CA's. So the CA key is never
//! handed to rustls, and no peer can make it sign on demand (issue #2454,
//! ePrint 2026/472).

use std::path::{Path, PathBuf};

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P384_SHA384, PKCS_ML_DSA_65, PublicKeyData as _, SanType,
    SerialNumber, SignatureAlgorithm,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use time::OffsetDateTime;

pub use crate::cluster_tls_kernel::SigAlg;
use crate::cluster_tls_kernel::{self as kernel, KeyCurve, P384_SCALAR_LEN};

/// The HKDF salt (domain-separation label) of the ECDSA P-384 CA derivation.
pub const CA_DERIVATION_LABEL: &[u8] = b"nanobpm/cluster-ca/v1";
/// The HKDF salt of the ML-DSA-65 CA derivation (issue #2454).
pub const MLDSA65_CA_DERIVATION_LABEL: &[u8] = b"nanobpm/cluster-ca/mldsa65/v1";
/// The length of an ML-DSA key-generation seed (FIPS 204 `ξ`).
pub const MLDSA_SEED_LEN: usize = 32;
/// The DNS name every auto-mode leaf carries, and the name the auto-mode
/// uplink verifies, whatever host the peer URL names. In auto mode identity is
/// cluster membership (holding the secret), not a host name; see ADR 0068.
pub const AUTO_SERVER_NAME: &str = "cluster.nanobpm.internal";
/// The subject common name of the derived ECDSA P-384 CA.
pub const AUTO_CA_COMMON_NAME: &str = "nanobpm cluster CA (auto, v1)";
/// The subject common name of the derived ML-DSA-65 CA.
pub const AUTO_MLDSA65_CA_COMMON_NAME: &str = "nanobpm cluster CA (auto, ML-DSA-65, v1)";
/// Lifetime of an auto-mode leaf certificate.
pub const AUTO_LEAF_LIFETIME: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 3600);
/// Back-dating of a fresh leaf, to absorb clock skew between peers.
const CLOCK_SKEW: time::Duration = time::Duration::minutes(5);

/// Every signature algorithm, in trust order. Auto mode trusts the derived CA
/// of each, so a node presenting either kind of leaf joins (see ADR 0069).
pub const ALL_SIG_ALGS: [SigAlg; 2] = [SigAlg::MlDsa65, SigAlg::EcdsaP384];

/// The rcgen algorithm for `alg`.
fn rcgen_alg(alg: SigAlg) -> &'static SignatureAlgorithm {
    match alg {
        SigAlg::MlDsa65 => &PKCS_ML_DSA_65,
        SigAlg::EcdsaP384 => &PKCS_ECDSA_P384_SHA384,
    }
}

/// The operator-facing name of `alg` (`NANOBPMN_CLUSTER_TLS_SIG` spelling).
pub fn sig_alg_name(alg: SigAlg) -> &'static str {
    match alg {
        SigAlg::MlDsa65 => "mldsa65",
        SigAlg::EcdsaP384 => "ecdsa-p384",
    }
}

/// The TLS 1.3 signature scheme a key of `alg` signs handshakes with.
pub fn sig_alg_scheme(alg: SigAlg) -> rustls::SignatureScheme {
    match alg {
        SigAlg::MlDsa65 => rustls::SignatureScheme::ML_DSA_65,
        SigAlg::EcdsaP384 => rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
    }
}

/// Why certificate material could not be produced or inspected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaError(pub String);

impl std::fmt::Display for CaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CaError {}

fn err(context: &str, e: impl std::fmt::Display) -> CaError {
    CaError(format!("{context}: {e}"))
}

/// A CA able to sign leaves: its certificate and (private) signing key.
///
/// Deliberately exposes no way to read or export the CA's private key: it
/// signs leaf certificates and nothing else (module docs).
pub struct Issuer {
    alg: SigAlg,
    cert: CertificateDer<'static>,
    cert_pem: String,
    spki: Vec<u8>,
    issuer: rcgen::Issuer<'static, KeyPair>,
}

impl std::fmt::Debug for Issuer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Issuer")
            .field("alg", &self.alg)
            .finish_non_exhaustive()
    }
}

/// A freshly issued leaf: its certificate and its own (random) private key.
pub struct Leaf {
    pub cert: CertificateDer<'static>,
    pub key: PrivateKeyDer<'static>,
}

impl Issuer {
    fn from_parts(
        alg: SigAlg,
        issuer: rcgen::Issuer<'static, KeyPair>,
        cert: CertificateDer<'static>,
        cert_pem: String,
    ) -> Self {
        Self {
            alg,
            cert,
            cert_pem,
            spki: issuer.key().subject_public_key_info(),
            issuer,
        }
    }

    /// The CA's signature algorithm.
    pub fn alg(&self) -> SigAlg {
        self.alg
    }

    /// The CA certificate (DER).
    pub fn cert_der(&self) -> CertificateDer<'static> {
        self.cert.clone()
    }

    /// The CA certificate (PEM).
    pub fn cert_pem(&self) -> String {
        self.cert_pem.clone()
    }

    /// The CA's SubjectPublicKeyInfo (DER).
    pub fn spki_der(&self) -> &[u8] {
        &self.spki
    }

    /// Issues a leaf of the CA's algorithm, valid for server and client
    /// authentication, with a fresh random key.
    pub fn issue_leaf(
        &self,
        common_name: &str,
        sans: &[String],
        not_before: OffsetDateTime,
        not_after: OffsetDateTime,
    ) -> Result<Leaf, CaError> {
        let (cert, key) = self.issue_leaf_pem(
            self.alg,
            LeafRole::Node,
            common_name,
            sans,
            not_before,
            not_after,
        )?;
        Ok(Leaf {
            cert: cert.der().clone(),
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        })
    }

    fn issue_leaf_pem(
        &self,
        leaf_alg: SigAlg,
        role: LeafRole,
        common_name: &str,
        sans: &[String],
        not_before: OffsetDateTime,
        not_after: OffsetDateTime,
    ) -> Result<(rcgen::Certificate, KeyPair), CaError> {
        let mut params = CertificateParams::default();
        params.subject_alt_names = sans.iter().map(|s| san(s)).collect::<Result<Vec<_>, _>>()?;
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = match role {
            LeafRole::Node => vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ],
            LeafRole::Client => vec![ExtendedKeyUsagePurpose::ClientAuth],
        };
        params.use_authority_key_identifier_extension = true;
        params.not_before = not_before;
        params.not_after = not_after;
        let key =
            KeyPair::generate_for(rcgen_alg(leaf_alg)).map_err(|e| err("generate leaf key", e))?;
        // Structural guard (#2454): a handshake key is never the CA key.
        if key.subject_public_key_info() == self.spki {
            return Err(CaError(
                "refusing to issue a leaf with the CA's own key".into(),
            ));
        }
        let cert = params
            .signed_by(&key, &self.issuer)
            .map_err(|e| err("sign leaf certificate", e))?;
        Ok((cert, key))
    }
}

/// What an issued leaf may authenticate as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LeafRole {
    /// A cluster node: server and client authentication.
    Node,
    /// A worker / API client of the public listener (#2631): client
    /// authentication only, so it can never pose as a server.
    Client,
}

fn san(s: &str) -> Result<SanType, CaError> {
    if let Ok(ip) = s.parse::<std::net::IpAddr>() {
        return Ok(SanType::IpAddress(ip));
    }
    let name = s
        .to_string()
        .try_into()
        .map_err(|e| err(&format!("invalid DNS name {s:?}"), e))?;
    Ok(SanType::DnsName(name))
}

/// The CA certificate parameters shared by derivation and `cluster-tls init`.
fn ca_params(
    common_name: &str,
    not_before: OffsetDateTime,
    not_after: OffsetDateTime,
) -> CertificateParams {
    let mut params = CertificateParams::default();
    params
        .distinguished_name
        .push(DnType::CommonName, common_name);
    params
        .distinguished_name
        .push(DnType::OrganizationName, "nanobpm");
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    params.not_before = not_before;
    params.not_after = not_after;
    params
}

struct HkdfLen(usize);
impl aws_lc_rs::hkdf::KeyType for HkdfLen {
    fn len(&self) -> usize {
        self.0
    }
}

/// The 48-byte P-384 scalar derived from `secret` (module docs).
pub fn derive_ca_scalar(secret: &[u8]) -> Result<[u8; P384_SCALAR_LEN], CaError> {
    use aws_lc_rs::hkdf;
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA384, CA_DERIVATION_LABEL).extract(secret);
    for counter in 0u8..=u8::MAX {
        let info = [b"ca-key".as_slice(), &[counter]];
        let mut out = [0u8; P384_SCALAR_LEN];
        prk.expand(&info, HkdfLen(P384_SCALAR_LEN))
            .and_then(|okm| okm.fill(&mut out))
            .map_err(|_| CaError("HKDF expand failed".into()))?;
        if kernel::is_valid_p384_scalar(&out) {
            return Ok(out);
        }
    }
    Err(CaError("no valid P-384 scalar derived".into()))
}

/// The 32-byte ML-DSA-65 key-generation seed derived from `secret` (module docs).
pub fn derive_mldsa65_seed(secret: &[u8]) -> Result<[u8; MLDSA_SEED_LEN], CaError> {
    use aws_lc_rs::hkdf;
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA384, MLDSA65_CA_DERIVATION_LABEL).extract(secret);
    let mut out = [0u8; MLDSA_SEED_LEN];
    prk.expand(&[b"ca-key".as_slice()], HkdfLen(MLDSA_SEED_LEN))
        .and_then(|okm| okm.fill(&mut out))
        .map_err(|_| CaError("HKDF expand failed".into()))?;
    Ok(out)
}

/// RFC 5915 `ECPrivateKey` for a P-384 scalar (the public key is omitted; it
/// is recomputed on load).
fn sec1_der(scalar: &[u8; P384_SCALAR_LEN]) -> Vec<u8> {
    // SEQUENCE { INTEGER 1, OCTET STRING scalar, [0] OID secp384r1 }
    let mut der = vec![0x30, 0x3e, 0x02, 0x01, 0x01, 0x04, 0x30];
    der.extend_from_slice(scalar);
    der.extend_from_slice(&[0xa0, 0x07, 0x06, 0x05, 0x2b, 0x81, 0x04, 0x00, 0x22]);
    der
}

/// The derived CA key pair of `alg` for `secret`, as PKCS#8.
fn derive_ca_pkcs8(secret: &[u8], alg: SigAlg) -> Result<Vec<u8>, CaError> {
    match alg {
        SigAlg::EcdsaP384 => {
            use aws_lc_rs::signature::{ECDSA_P384_SHA384_ASN1_SIGNING, EcdsaKeyPair};
            let scalar = derive_ca_scalar(secret)?;
            let pair = EcdsaKeyPair::from_private_key_der(
                &ECDSA_P384_SHA384_ASN1_SIGNING,
                &sec1_der(&scalar),
            )
            .map_err(|e| err("load derived CA key", e))?;
            let doc = pair
                .to_pkcs8v1()
                .map_err(|e| err("encode derived CA key", e))?;
            Ok(doc.as_ref().to_vec())
        }
        SigAlg::MlDsa65 => {
            use aws_lc_rs::signature::{ML_DSA_65_SIGNING, PqdsaKeyPair};
            let seed = derive_mldsa65_seed(secret)?;
            let pair = PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, &seed)
                .map_err(|e| err("derive ML-DSA-65 CA key from seed", e))?;
            let doc = pair
                .to_pkcs8v1()
                .map_err(|e| err("encode derived CA key", e))?;
            Ok(doc.as_ref().to_vec())
        }
    }
}

/// The auto-mode CA of `alg` for `secret` (module docs). Deterministic in its
/// key pair, subject and validity window.
pub fn derive_ca(secret: &[u8], alg: SigAlg) -> Result<Issuer, CaError> {
    let pkcs8 = derive_ca_pkcs8(secret, alg)?;
    let key = KeyPair::from_pkcs8_der_and_sign_algo(
        &PrivatePkcs8KeyDer::from(pkcs8.as_slice()),
        rcgen_alg(alg),
    )
    .map_err(|e| err("load derived CA key", e))?;
    let common_name = match alg {
        SigAlg::EcdsaP384 => AUTO_CA_COMMON_NAME,
        SigAlg::MlDsa65 => AUTO_MLDSA65_CA_COMMON_NAME,
    };
    let mut params = ca_params(
        common_name,
        time::macros::datetime!(2025-01-01 0:00 UTC),
        time::macros::datetime!(2125-01-01 0:00 UTC),
    );
    // A serial derived from the public key keeps the certificate stable.
    let digest = <sha2::Sha384 as sha2::Digest>::digest(key.subject_public_key_info());
    let mut serial = digest.get(..16).map(<[u8]>::to_vec).unwrap_or_default();
    if let Some(first) = serial.first_mut() {
        *first &= 0x7f;
    }
    params.serial_number = Some(SerialNumber::from_slice(&serial));
    let cert = params
        .self_signed(&key)
        .map_err(|e| err("self-sign derived CA", e))?;
    Ok(Issuer::from_parts(
        alg,
        rcgen::Issuer::new(params, key),
        cert.der().clone(),
        cert.pem(),
    ))
}

/// A fresh auto-mode leaf for this node, signed by `ca`, valid from a few
/// minutes ago for [`AUTO_LEAF_LIFETIME`].
pub fn auto_leaf(ca: &Issuer, node_label: &str, now: OffsetDateTime) -> Result<Leaf, CaError> {
    let lifetime =
        time::Duration::try_from(AUTO_LEAF_LIFETIME).map_err(|e| err("leaf lifetime", e))?;
    ca.issue_leaf(
        &format!("nanobpm node {node_label}"),
        &[AUTO_SERVER_NAME.to_string()],
        now - CLOCK_SKEW,
        now + lifetime,
    )
}

// ---------------------------------------------------------------------------
// Inspection of operator-supplied (files mode) certificates.
// ---------------------------------------------------------------------------

/// The curve of a certificate's public key.
pub fn cert_curve(der: &[u8]) -> Result<KeyCurve, CaError> {
    use x509_parser::oid_registry::{OID_EC_P256, OID_KEY_TYPE_EC_PUBLIC_KEY, OID_NIST_EC_P384};
    let (_, cert) =
        x509_parser::parse_x509_certificate(der).map_err(|e| err("parse certificate", e))?;
    let alg = &cert.public_key().algorithm;
    if alg.algorithm != OID_KEY_TYPE_EC_PUBLIC_KEY {
        return Ok(KeyCurve::Other);
    }
    let curve = alg.parameters.as_ref().and_then(|p| p.as_oid().ok());
    Ok(match curve {
        Some(oid) if oid == OID_EC_P256 => KeyCurve::P256,
        Some(oid) if oid == OID_NIST_EC_P384 => KeyCurve::P384,
        _ => KeyCurve::Other,
    })
}

/// The ML-DSA-65 public key algorithm OID (FIPS 204, RFC 9881).
const OID_ML_DSA_65: &[u64] = &[2, 16, 840, 1, 101, 3, 4, 3, 18];

/// The cluster signature algorithm of a certificate's public key, or `None`
/// when it is neither ML-DSA-65 nor ECDSA P-384.
pub fn cert_sig_alg(der: &[u8]) -> Result<Option<SigAlg>, CaError> {
    if cert_curve(der)? == KeyCurve::P384 {
        return Ok(Some(SigAlg::EcdsaP384));
    }
    let (_, cert) =
        x509_parser::parse_x509_certificate(der).map_err(|e| err("parse certificate", e))?;
    let oid = &cert.public_key().algorithm.algorithm;
    let is_mldsa65 = oid
        .iter()
        .is_some_and(|arcs| arcs.eq(OID_ML_DSA_65.iter().copied()));
    Ok(is_mldsa65.then_some(SigAlg::MlDsa65))
}

/// A certificate's SubjectPublicKeyInfo, DER.
pub fn cert_spki_der(der: &[u8]) -> Result<Vec<u8>, CaError> {
    let (_, cert) =
        x509_parser::parse_x509_certificate(der).map_err(|e| err("parse certificate", e))?;
    Ok(cert.public_key().raw.to_vec())
}

/// A certificate's validity window, Unix seconds `(not_before, not_after)`.
pub fn cert_validity(der: &[u8]) -> Result<(i64, i64), CaError> {
    let (_, cert) =
        x509_parser::parse_x509_certificate(der).map_err(|e| err("parse certificate", e))?;
    let v = cert.validity();
    Ok((v.not_before.timestamp(), v.not_after.timestamp()))
}

// ---------------------------------------------------------------------------
// `cluster-tls` subcommand (option A tooling).
// ---------------------------------------------------------------------------

/// `cluster-tls` usage text.
pub const CLI_USAGE: &str = "\
usage:
  cluster-tls init  --out <dir> [--alg mldsa65|ecdsa-p384]
      writes <dir>/ca.pem and <dir>/ca-key.pem (mode 0600); refuses to overwrite
  cluster-tls issue --ca <dir> --node <name> --san <dns-or-ip>[,...] [--days 365]
                    [--alg mldsa65|ecdsa-p384] --out <dir>
      writes <dir>/<name>.pem and <dir>/<name>-key.pem signed by <dir>/ca.pem, then prints
      the NANOBPMN_CLUSTER_TLS_CERT/KEY/CA lines for the node
  cluster-tls issue-client --ca <dir> --name <client> [--san <dns-or-ip>[,...]] [--days 365]
                    [--alg mldsa65|ecdsa-p384] --out <dir>
      writes <dir>/<client>.pem and <dir>/<client>-key.pem, a client-authentication-only
      certificate signed by <dir>/ca.pem for a worker of the public listener, then prints
      the [server.tls] client-ca setting that verifies it

--alg defaults to mldsa65 (ML-DSA-65, FIPS 204, post-quantum). Use ecdsa-p384
(CNSA 1.0) for peers that cannot verify ML-DSA-65. There is no P-256 option.
See docs/security/cluster.md.";

/// Default validity of a `cluster-tls issue` certificate, in days.
pub const DEFAULT_ISSUE_DAYS: i64 = 365;
/// Validity of a `cluster-tls init` CA, in days.
pub const INIT_CA_DAYS: i64 = 3650;

fn flag<'a>(args: &'a [String], name: &str) -> Result<Option<&'a str>, String> {
    let mut found = None;
    let mut i = 0;
    while i < args.len() {
        if args.get(i).map(String::as_str) == Some(name) {
            let v = args
                .get(i + 1)
                .ok_or_else(|| format!("{name} needs a value"))?;
            found = Some(v.as_str());
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(found)
}

fn check_flags(args: &[String], allowed: &[&str]) -> Result<(), String> {
    let mut i = 0;
    while i < args.len() {
        let a = args.get(i).map(String::as_str).unwrap_or_default();
        if !allowed.contains(&a) {
            return Err(format!("unknown argument {a:?}"));
        }
        i += 2;
    }
    Ok(())
}

/// Writes `contents` to a new file (never overwrites), with `mode` on Unix.
fn write_new(path: &Path, contents: &str, mode: u32) -> Result<(), String> {
    use std::io::Write as _;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;
    let mut f = opts.open(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            format!("{} already exists; refusing to overwrite", path.display())
        } else {
            format!("cannot create {}: {e}", path.display())
        }
    })?;
    f.write_all(contents.as_bytes())
        .map_err(|e| format!("cannot write {}: {e}", path.display()))
}

fn absolute(p: &Path) -> PathBuf {
    std::path::absolute(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Runs `cluster-tls <args>` at the current time.
pub fn run_cli_now(args: &[String]) -> Result<String, String> {
    run_cli(args, OffsetDateTime::now_utc())
}

/// Runs `cluster-tls <args>` at time `now`; returns what to print on success.
pub fn run_cli(args: &[String], now: OffsetDateTime) -> Result<String, String> {
    match args.first().map(String::as_str) {
        Some("init") => {
            let rest = args.get(1..).unwrap_or_default();
            check_flags(rest, &["--out", "--alg"])?;
            let out = flag(rest, "--out")?.ok_or("init needs --out <dir>")?;
            cli_init(Path::new(out), alg_flag(rest)?, now)
        }
        Some("issue") => {
            let rest = args.get(1..).unwrap_or_default();
            check_flags(
                rest,
                &["--ca", "--node", "--san", "--days", "--out", "--alg"],
            )?;
            let alg = alg_flag(rest)?;
            let ca = flag(rest, "--ca")?.ok_or("issue needs --ca <dir>")?;
            let node = flag(rest, "--node")?.ok_or("issue needs --node <name>")?;
            let sans = flag(rest, "--san")?.ok_or("issue needs --san <dns-or-ip>[,...]")?;
            let days = days_flag(rest)?;
            let out = flag(rest, "--out")?.ok_or("issue needs --out <dir>")?;
            cli_issue(
                &IssueArgs {
                    ca_dir: Path::new(ca),
                    node,
                    sans,
                    days,
                    alg,
                    out: Path::new(out),
                },
                now,
            )
        }
        Some("issue-client") => {
            let rest = args.get(1..).unwrap_or_default();
            check_flags(
                rest,
                &["--ca", "--name", "--san", "--days", "--out", "--alg"],
            )?;
            let alg = alg_flag(rest)?;
            let ca = flag(rest, "--ca")?.ok_or("issue-client needs --ca <dir>")?;
            let name = flag(rest, "--name")?.ok_or("issue-client needs --name <client>")?;
            let out = flag(rest, "--out")?.ok_or("issue-client needs --out <dir>")?;
            cli_issue_client(
                &IssueArgs {
                    ca_dir: Path::new(ca),
                    node: name,
                    sans: flag(rest, "--san")?.unwrap_or_default(),
                    days: days_flag(rest)?,
                    alg,
                    out: Path::new(out),
                },
                now,
            )
        }
        Some("-h" | "--help" | "help") | None => Ok(CLI_USAGE.to_string()),
        Some(other) => Err(format!(
            "unknown cluster-tls command {other:?}\n{CLI_USAGE}"
        )),
    }
}

/// `--days`, defaulting to [`DEFAULT_ISSUE_DAYS`].
fn days_flag(args: &[String]) -> Result<i64, String> {
    match flag(args, "--days")? {
        Some(d) => d
            .parse::<i64>()
            .ok()
            .filter(|d| (1..=3650).contains(d))
            .ok_or_else(|| "--days must be a whole number between 1 and 3650".into()),
        None => Ok(DEFAULT_ISSUE_DAYS),
    }
}

/// `--alg`, defaulting to [`kernel::DEFAULT_SIG_ALG`].
fn alg_flag(args: &[String]) -> Result<SigAlg, String> {
    match flag(args, "--alg")? {
        None => Ok(kernel::DEFAULT_SIG_ALG),
        Some(v) => kernel::parse_sig_alg(v.as_bytes())
            .ok_or_else(|| "--alg must be `mldsa65` or `ecdsa-p384` (there is no P-256)".into()),
    }
}

fn alg_label(alg: SigAlg) -> &'static str {
    match alg {
        SigAlg::MlDsa65 => "ML-DSA-65",
        SigAlg::EcdsaP384 => "ECDSA P-384",
    }
}

fn cli_init(out: &Path, alg: SigAlg, now: OffsetDateTime) -> Result<String, String> {
    std::fs::create_dir_all(out).map_err(|e| format!("cannot create {}: {e}", out.display()))?;
    let (ca_pem, key_pem) = (out.join("ca.pem"), out.join("ca-key.pem"));
    for p in [&ca_pem, &key_pem] {
        if p.exists() {
            return Err(format!(
                "{} already exists; refusing to overwrite",
                p.display()
            ));
        }
    }
    let key = KeyPair::generate_for(rcgen_alg(alg)).map_err(|e| e.to_string())?;
    let cert = ca_params(
        "nanobpm cluster CA",
        now - CLOCK_SKEW,
        now + time::Duration::days(INIT_CA_DAYS),
    )
    .self_signed(&key)
    .map_err(|e| e.to_string())?;
    write_new(&key_pem, &key.serialize_pem(), 0o600)?;
    write_new(&ca_pem, &cert.pem(), 0o600)?;
    Ok(format!(
        "wrote {} and {} ({}). Keep ca-key.pem offline.",
        absolute(&ca_pem).display(),
        absolute(&key_pem).display(),
        alg_label(alg)
    ))
}

struct IssueArgs<'a> {
    ca_dir: &'a Path,
    node: &'a str,
    sans: &'a str,
    days: i64,
    alg: SigAlg,
    out: &'a Path,
}

/// A leaf issued by `cluster-tls issue` / `issue-client`, written to disk.
struct Issued {
    cert: PathBuf,
    key: PathBuf,
    ca: PathBuf,
}

/// The one issuance path shared by `issue` (node) and `issue-client`
/// (worker): validates the arguments and the on-disk CA, then signs and
/// writes `<out>/<name>.pem` and `<out>/<name>-key.pem`.
fn issue_to_disk(a: &IssueArgs<'_>, role: LeafRole, now: OffsetDateTime) -> Result<Issued, String> {
    let IssueArgs {
        ca_dir,
        node,
        sans,
        days,
        alg,
        out,
    } = *a;
    let flag_name = match role {
        LeafRole::Node => "--node",
        LeafRole::Client => "--name",
    };
    if node.is_empty()
        || !node
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err(format!(
            "{flag_name} must be letters, digits, '-', '_' or '.'"
        ));
    }
    let sans: Vec<String> = sans
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if sans.is_empty() && role == LeafRole::Node {
        return Err("--san needs at least one DNS name or IP address".into());
    }
    let ca_pem_path = ca_dir.join("ca.pem");
    let read = |p: &Path| {
        std::fs::read_to_string(p).map_err(|e| format!("cannot read {}: {e}", p.display()))
    };
    let ca_pem = read(&ca_pem_path)?;
    let ca_key = KeyPair::from_pem(&read(&ca_dir.join("ca-key.pem"))?)
        .map_err(|e| format!("cannot load ca-key.pem: {e}"))?;
    let ca_der = CertificateDer::from_pem_slice(ca_pem.as_bytes())
        .map_err(|e| format!("cannot parse ca.pem: {e}"))?;
    let Some(ca_alg) = cert_sig_alg(&ca_der).map_err(|e| e.to_string())? else {
        return Err(
            "the CA in ca.pem is neither ML-DSA-65 nor ECDSA P-384; create one with `cluster-tls init`"
                .into(),
        );
    };
    // Every precondition is checked before any output is written.
    if cert_spki_der(&ca_der).map_err(|e| e.to_string())? != ca_key.subject_public_key_info() {
        return Err("ca-key.pem does not match ca.pem (different key pair)".into());
    }
    let (ca_not_before, ca_not_after) = cert_validity(&ca_der).map_err(|e| e.to_string())?;
    if kernel::classify_expiry(now.unix_timestamp(), ca_not_before, ca_not_after, 0)
        == kernel::ExpiryClass::Expired
    {
        return Err("the CA in ca.pem is not valid now (expired or not yet valid)".into());
    }
    // An issuer with the on-disk CA's subject and key, so issued leaves chain
    // to ca.pem.
    let rc_issuer = rcgen::Issuer::from_ca_cert_der(&ca_der, ca_key)
        .map_err(|e| format!("cannot load ca.pem: {e}"))?;
    let issuer = Issuer::from_parts(ca_alg, rc_issuer, ca_der.clone(), ca_pem.clone());
    let mut not_after = now + time::Duration::days(days);
    if not_after.unix_timestamp() > ca_not_after {
        not_after = OffsetDateTime::from_unix_timestamp(ca_not_after).map_err(|e| e.to_string())?;
    }
    let (cert, key) = issuer
        .issue_leaf_pem(alg, role, node, &sans, now - CLOCK_SKEW, not_after)
        .map_err(|e| e.to_string())?;
    std::fs::create_dir_all(out).map_err(|e| format!("cannot create {}: {e}", out.display()))?;
    let (cert_path, key_path) = (
        out.join(format!("{node}.pem")),
        out.join(format!("{node}-key.pem")),
    );
    if key_path.exists() {
        return Err(format!(
            "{} already exists; refusing to overwrite",
            key_path.display()
        ));
    }
    write_new(&cert_path, &cert.pem(), 0o644)?;
    write_new(&key_path, &key.serialize_pem(), 0o600)?;
    Ok(Issued {
        cert: absolute(&cert_path),
        key: absolute(&key_path),
        ca: absolute(&ca_pem_path),
    })
}

fn cli_issue(a: &IssueArgs<'_>, now: OffsetDateTime) -> Result<String, String> {
    let i = issue_to_disk(a, LeafRole::Node, now)?;
    Ok(format!(
        "NANOBPMN_CLUSTER_TLS_CERT={}\nNANOBPMN_CLUSTER_TLS_KEY={}\nNANOBPMN_CLUSTER_TLS_CA={}",
        i.cert.display(),
        i.key.display(),
        i.ca.display()
    ))
}

/// `cluster-tls issue-client` (#2631): a worker client certificate for the
/// public listener's `[server.tls] client-ca`, from the same CA tooling.
fn cli_issue_client(a: &IssueArgs<'_>, now: OffsetDateTime) -> Result<String, String> {
    let i = issue_to_disk(a, LeafRole::Client, now)?;
    Ok(format!(
        "# worker client certificate (client authentication only)\n\
         cert = {cert:?}\n\
         key = {key:?}\n\
         # server: verify it on the public listener\n\
         [server.tls]\n\
         client-ca = {ca:?}\n\
         # or NANOBPMN_TLS_CLIENT_CA={ca}",
        cert = i.cert.display().to_string(),
        key = i.key.display().to_string(),
        ca = i.ca.display().to_string(),
    ))
}

use rustls::pki_types::pem::PemObject as _;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derivation_is_deterministic_and_secret_bound() {
        for alg in ALL_SIG_ALGS {
            let a = derive_ca(b"cluster-secret-one", alg).unwrap();
            let b = derive_ca(b"cluster-secret-one", alg).unwrap();
            let c = derive_ca(b"cluster-secret-two", alg).unwrap();
            assert_eq!(
                a.spki_der(),
                b.spki_der(),
                "{alg:?}: same secret, same CA key"
            );
            // The CA certificate's subject and key are identical; its bytes
            // may not be: ML-DSA signing is hedged (randomized), so the
            // self-signature differs per derivation. Trust anchors are subject
            // plus key, so every node still trusts every other node's leaves.
            assert_ne!(
                a.spki_der(),
                c.spki_der(),
                "{alg:?}: other secret, other CA"
            );
            assert_eq!(cert_sig_alg(&a.cert_der()).unwrap(), Some(alg));
        }
        // The two algorithms' CAs are distinct (domain-separated labels).
        let m = derive_ca(b"cluster-secret-one", SigAlg::MlDsa65).unwrap();
        let e = derive_ca(b"cluster-secret-one", SigAlg::EcdsaP384).unwrap();
        assert_ne!(m.spki_der(), e.spki_der());
        assert_eq!(cert_curve(&e.cert_der()).unwrap(), KeyCurve::P384);
        assert_eq!(
            derive_ca_scalar(b"cluster-secret-one").unwrap(),
            derive_ca_scalar(b"cluster-secret-one").unwrap()
        );
    }

    /// Pins the derivation: a change to the label, the HKDF parameters or the
    /// encoding is a cluster-splitting change and must be a new version.
    #[test]
    fn derivation_known_answer() {
        let scalar = derive_ca_scalar(b"nanobpm-known-answer").unwrap();
        let hex: String = scalar.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, KNOWN_ANSWER);
        let seed = derive_mldsa65_seed(b"nanobpm-known-answer").unwrap();
        let hex: String = seed.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, MLDSA65_KNOWN_ANSWER);
    }

    /// Cross-checked against an independent HKDF (Python `hmac`/`hashlib`).
    const KNOWN_ANSWER: &str = "c6a376c65a7570daf0fb1c245896e6894914f9dde4491b8741cddaec1456742c33865610648165fb7b848a53e2da019b";
    /// Cross-checked the same way: `HKDF-Expand(HKDF-Extract(SHA-384,
    /// "nanobpm/cluster-ca/mldsa65/v1", secret), "ca-key", 32)`.
    const MLDSA65_KNOWN_ANSWER: &str =
        "8f2e4f86ec1cb785c17927ae79c26a77a32e7afdac3b006daa325c5885f547eb";

    /// The ML-DSA CA key is a pure function of the seed (FIPS 204
    /// `KeyGen_internal`): the same seed yields the same public key through
    /// aws-lc-rs directly, independent of our PKCS#8 round trip.
    #[test]
    fn mldsa_key_is_seed_deterministic() {
        use aws_lc_rs::signature::{KeyPair as _, ML_DSA_65_SIGNING, PqdsaKeyPair};
        let seed = derive_mldsa65_seed(b"s").unwrap();
        let a = PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, &seed).unwrap();
        let b = PqdsaKeyPair::from_seed(&ML_DSA_65_SIGNING, &seed).unwrap();
        assert_eq!(a.public_key().as_ref(), b.public_key().as_ref());
        let ca = derive_ca(b"s", SigAlg::MlDsa65).unwrap();
        let spki = ca.spki_der();
        let raw = a.public_key().as_ref();
        assert!(spki.ends_with(raw), "derived CA carries the seed's key");
    }

    #[test]
    fn leaf_matches_alg_and_is_short_lived() {
        for alg in ALL_SIG_ALGS {
            let ca = derive_ca(b"s", alg).unwrap();
            let now = OffsetDateTime::now_utc();
            let leaf = auto_leaf(&ca, "0", now).unwrap();
            assert_eq!(cert_sig_alg(&leaf.cert).unwrap(), Some(alg));
            let (nb, na) = cert_validity(&leaf.cert).unwrap();
            assert!(nb <= now.unix_timestamp());
            assert!(na - now.unix_timestamp() <= 7 * 86_400);
        }
    }

    /// #2454 scope item 11 (defect class: the CA key signing handshakes): no
    /// issued leaf ever carries the CA's key, for either algorithm.
    #[test]
    fn leaf_key_is_never_the_ca_key() {
        for alg in ALL_SIG_ALGS {
            let ca = derive_ca(b"s", alg).unwrap();
            for _ in 0..4 {
                let leaf = auto_leaf(&ca, "0", OffsetDateTime::now_utc()).unwrap();
                assert_ne!(cert_spki_der(&leaf.cert).unwrap(), ca.spki_der());
            }
        }
    }

    #[test]
    fn cli_init_and_issue_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let ca_dir = dir.path().join("ca");
        let now = OffsetDateTime::now_utc();
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        run_cli(&s(&["init", "--out", ca_dir.to_str().unwrap()]), now).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(ca_dir.join("ca-key.pem"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let again = run_cli(&s(&["init", "--out", ca_dir.to_str().unwrap()]), now).unwrap_err();
        assert!(again.contains("refusing to overwrite"), "{again}");
        let out = dir.path().join("node");
        let printed = run_cli(
            &s(&[
                "issue",
                "--ca",
                ca_dir.to_str().unwrap(),
                "--node",
                "node-a",
                "--san",
                "localhost,127.0.0.1",
                "--days",
                "30",
                "--out",
                out.to_str().unwrap(),
            ]),
            now,
        )
        .unwrap();
        assert!(printed.contains("NANOBPMN_CLUSTER_TLS_CERT="), "{printed}");
        assert!(printed.contains("NANOBPMN_CLUSTER_TLS_KEY="), "{printed}");
        assert!(printed.contains("NANOBPMN_CLUSTER_TLS_CA="), "{printed}");
        let leaf = CertificateDer::from_pem_file(out.join("node-a.pem")).unwrap();
        assert_eq!(
            cert_sig_alg(&leaf).unwrap(),
            Some(SigAlg::MlDsa65),
            "ML-DSA-65 by default"
        );
        let ca_der = CertificateDer::from_pem_file(ca_dir.join("ca.pem")).unwrap();
        assert_eq!(cert_sig_alg(&ca_der).unwrap(), Some(SigAlg::MlDsa65));
        let (_, na) = cert_validity(&leaf).unwrap();
        assert!(na <= now.unix_timestamp() + 30 * 86_400);
        // The issued pair loads as a files-mode cluster identity.
        let paths = crate::cluster_tls::ClusterTlsPaths {
            cert: Some(out.join("node-a.pem")),
            key: Some(out.join("node-a-key.pem")),
            ca: Some(ca_dir.join("ca.pem")),
        };
        crate::cluster_tls::server_config(&paths).unwrap().unwrap();
        assert!(run_cli(&s(&["issue", "--ca", "x"]), now).is_err());
        assert!(run_cli(&s(&["bogus"]), now).is_err());
        assert!(
            run_cli(&s(&["init", "--p256"]), now).is_err(),
            "no P-256 option"
        );
        assert!(
            run_cli(&s(&["init", "--out", "x", "--alg", "ecdsa-p256"]), now).is_err(),
            "no P-256 option"
        );
    }

    /// The classical escape hatch: `--alg ecdsa-p384` CA and leaf, and an
    /// ML-DSA leaf under a P-384 CA, both load as files-mode identities.
    #[test]
    fn cli_ecdsa_escape_hatch_and_mixed_chain() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca");
        let now = OffsetDateTime::now_utc();
        let mut init: Vec<String> = ["init", "--out", ca.to_str().unwrap(), "--alg", "ecdsa-p384"]
            .iter()
            .map(|x| x.to_string())
            .collect();
        run_cli(&init, now).unwrap();
        let ca_der = CertificateDer::from_pem_file(ca.join("ca.pem")).unwrap();
        assert_eq!(cert_curve(&ca_der).unwrap(), KeyCurve::P384);
        for (alg, want) in [
            ("ecdsa-p384", SigAlg::EcdsaP384),
            ("mldsa65", SigAlg::MlDsa65),
        ] {
            let out = dir.path().join(alg);
            let mut args = issue_args(&ca, &out);
            args.extend(["--alg".to_string(), alg.to_string()]);
            run_cli(&args, now).unwrap();
            let leaf = CertificateDer::from_pem_file(out.join("node-a.pem")).unwrap();
            assert_eq!(cert_sig_alg(&leaf).unwrap(), Some(want));
            let paths = crate::cluster_tls::ClusterTlsPaths {
                cert: Some(out.join("node-a.pem")),
                key: Some(out.join("node-a-key.pem")),
                ca: Some(ca.join("ca.pem")),
            };
            crate::cluster_tls::server_config(&paths).unwrap().unwrap();
            crate::cluster_tls::client_config(&paths).unwrap();
        }
        init[1] = "--bogus".into();
        assert!(run_cli(&init, now).is_err());
    }

    fn issue_args(ca: &Path, out: &Path) -> Vec<String> {
        [
            "issue",
            "--ca",
            ca.to_str().unwrap(),
            "--node",
            "node-a",
            "--san",
            "localhost",
            "--out",
            out.to_str().unwrap(),
        ]
        .iter()
        .map(|x| x.to_string())
        .collect()
    }

    /// #2631: `issue-client` signs a client-authentication-only worker
    /// certificate with the same CA, refuses to overwrite, and prints the
    /// `[server.tls] client-ca` setting that verifies it.
    #[test]
    fn cli_issue_client_is_client_auth_only() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca");
        let now = OffsetDateTime::now_utc();
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        run_cli(&s(&["init", "--out", ca.to_str().unwrap()]), now).unwrap();
        let out = dir.path().join("w");
        let args = s(&[
            "issue-client",
            "--ca",
            ca.to_str().unwrap(),
            "--name",
            "worker-1",
            "--days",
            "30",
            "--out",
            out.to_str().unwrap(),
        ]);
        let printed = run_cli(&args, now).unwrap();
        assert!(printed.contains("[server.tls]"), "{printed}");
        assert!(printed.contains("client-ca = "), "{printed}");
        assert!(printed.contains("NANOBPMN_TLS_CLIENT_CA="), "{printed}");
        let der = CertificateDer::from_pem_file(out.join("worker-1.pem")).unwrap();
        assert_eq!(cert_sig_alg(&der).unwrap(), Some(SigAlg::MlDsa65));
        let (_, cert) = x509_parser::parse_x509_certificate(&der).unwrap();
        let eku = cert.extended_key_usage().unwrap().unwrap().value;
        assert!(eku.client_auth && !eku.server_auth, "{eku:?}");
        let ca_der = CertificateDer::from_pem_file(ca.join("ca.pem")).unwrap();
        assert_eq!(
            cert.issuer(),
            x509_parser::parse_x509_certificate(&ca_der)
                .unwrap()
                .1
                .subject()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(out.join("worker-1-key.pem"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let again = run_cli(&args, now).unwrap_err();
        assert!(again.contains("refusing to overwrite"), "{again}");
        assert!(run_cli(&s(&["issue-client", "--ca", ca.to_str().unwrap()]), now).is_err());
        let bad = run_cli(
            &s(&["issue-client", "--ca", "x", "--name", "a/b", "--out", "y"]),
            now,
        )
        .unwrap_err();
        assert!(bad.contains("--name"), "{bad}");
        assert!(run_cli(&s(&["issue-client", "--node", "w"]), now).is_err());
    }

    /// #2629 review: a `ca-key.pem` from another CA must be refused before
    /// anything is written, not silently re-signed into a different issuer.
    #[test]
    fn cli_issue_refuses_mismatched_ca_key() {
        let dir = tempfile::tempdir().unwrap();
        let now = OffsetDateTime::now_utc();
        let (a, b) = (dir.path().join("a"), dir.path().join("b"));
        for d in [&a, &b] {
            run_cli(
                &["init".into(), "--out".into(), d.to_str().unwrap().into()],
                now,
            )
            .unwrap();
        }
        std::fs::copy(b.join("ca-key.pem"), a.join("ca-key.pem")).unwrap();
        let out = dir.path().join("node");
        let e = run_cli(&issue_args(&a, &out), now).unwrap_err();
        assert!(e.contains("does not match"), "{e}");
        assert!(!out.join("node-a.pem").exists() && !out.join("node-a-key.pem").exists());
    }

    /// #2629 review: an expired (or not yet valid) CA must be refused before
    /// anything is written, never clamp the leaf's expiry into the past.
    #[test]
    fn cli_issue_refuses_ca_outside_its_validity() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca");
        let created = OffsetDateTime::now_utc();
        run_cli(
            &["init".into(), "--out".into(), ca.to_str().unwrap().into()],
            created,
        )
        .unwrap();
        let ca_der = CertificateDer::from_pem_file(ca.join("ca.pem")).unwrap();
        let (nb, na) = cert_validity(&ca_der).unwrap();
        for at in [na + 60, nb - 86_400] {
            let now = OffsetDateTime::from_unix_timestamp(at).unwrap();
            let out = dir.path().join(format!("node-{at}"));
            let e = run_cli(&issue_args(&ca, &out), now).unwrap_err();
            assert!(e.contains("not valid"), "{e}");
            assert!(!out.exists(), "nothing may be written");
        }
    }
}
