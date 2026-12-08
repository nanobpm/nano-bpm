//! Certificate material for cluster mTLS (issue #2575): the auto-mode CA derived
//! from the cluster secret, in-memory leaf issuance, inspection of operator
//! supplied files (curve, validity), and the `cluster-tls init` / `cluster-tls
//! issue` tooling of option A.
//!
//! Every key this module generates is **ECDSA P-384** (CNSA 1.0). There is no
//! P-256 option anywhere (see the "No P-256" scope of #2575). The decisions
//! (scalar validity, expiry, curve policy) live in the pure
//! [`crate::cluster_tls_kernel`]; this module gathers the inputs and acts.
//!
//! ## Auto-mode derivation (`nanobpm/cluster-ca/v1`)
//!
//! `prk = HKDF-Extract(SHA-384, salt = "nanobpm/cluster-ca/v1", ikm = secret)`,
//! then `scalar = HKDF-Expand(prk, "ca-key" || counter, 48)` for
//! `counter = 0, 1, …` until the 48 bytes are a valid P-384 scalar
//! ([`crate::cluster_tls_kernel::is_valid_p384_scalar`]; a retry has
//! probability ~2⁻¹⁹⁰). Every node holding the same secret derives the same CA
//! key pair and builds a CA certificate with the same subject and key, so a
//! leaf one node signs verifies against the CA certificate another node built.
//! The label is versioned: a change of scheme (e.g. ML-DSA, #2454) uses a new
//! label, never a silent reinterpretation of `v1`.

use std::path::{Path, PathBuf};

use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose, PKCS_ECDSA_P384_SHA384, SanType, SerialNumber,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use time::OffsetDateTime;

use crate::cluster_tls_kernel::{self as kernel, KeyCurve, P384_SCALAR_LEN};

/// The HKDF salt (domain-separation label) of the auto-mode CA derivation.
pub const CA_DERIVATION_LABEL: &[u8] = b"nanobpm/cluster-ca/v1";
/// The DNS name every auto-mode leaf carries, and the name the auto-mode
/// uplink verifies, whatever host the peer URL names. In auto mode identity is
/// cluster membership (holding the secret), not a host name; see ADR 0068.
pub const AUTO_SERVER_NAME: &str = "cluster.nanobpm.internal";
/// The subject common name of the derived CA.
pub const AUTO_CA_COMMON_NAME: &str = "nanobpm cluster CA (auto, v1)";
/// Lifetime of an auto-mode leaf certificate.
pub const AUTO_LEAF_LIFETIME: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 3600);
/// Back-dating of a fresh leaf, to absorb clock skew between peers.
const CLOCK_SKEW: time::Duration = time::Duration::minutes(5);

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

/// A CA able to sign leaves: its certificate and key pair.
pub struct Issuer {
    cert: Certificate,
    key: KeyPair,
}

impl std::fmt::Debug for Issuer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Issuer").finish_non_exhaustive()
    }
}

impl Issuer {
    /// The CA certificate (DER).
    pub fn cert_der(&self) -> CertificateDer<'static> {
        self.cert.der().clone()
    }

    /// The CA certificate (PEM).
    pub fn cert_pem(&self) -> String {
        self.cert.pem()
    }

    /// Issues a P-384 leaf valid for server and client authentication.
    pub fn issue_leaf(
        &self,
        common_name: &str,
        sans: &[String],
        not_before: OffsetDateTime,
        not_after: OffsetDateTime,
    ) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>), CaError> {
        let (cert, key) = self.issue_leaf_pem(common_name, sans, not_before, not_after)?;
        let der = CertificateDer::from(cert.der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
        Ok((der, key_der))
    }

    fn issue_leaf_pem(
        &self,
        common_name: &str,
        sans: &[String],
        not_before: OffsetDateTime,
        not_after: OffsetDateTime,
    ) -> Result<(Certificate, KeyPair), CaError> {
        let mut params = CertificateParams::default();
        params.subject_alt_names = sans.iter().map(|s| san(s)).collect::<Result<Vec<_>, _>>()?;
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        params.use_authority_key_identifier_extension = true;
        params.not_before = not_before;
        params.not_after = not_after;
        let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384)
            .map_err(|e| err("generate P-384 leaf key", e))?;
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .map_err(|e| err("sign leaf certificate", e))?;
        Ok((cert, key))
    }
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

/// The 48-byte P-384 scalar derived from `secret` (module docs).
pub fn derive_ca_scalar(secret: &[u8]) -> Result<[u8; P384_SCALAR_LEN], CaError> {
    use aws_lc_rs::hkdf;
    struct Len48;
    impl hkdf::KeyType for Len48 {
        fn len(&self) -> usize {
            P384_SCALAR_LEN
        }
    }
    let prk = hkdf::Salt::new(hkdf::HKDF_SHA384, CA_DERIVATION_LABEL).extract(secret);
    for counter in 0u8..=u8::MAX {
        let info = [b"ca-key".as_slice(), &[counter]];
        let mut out = [0u8; P384_SCALAR_LEN];
        prk.expand(&info, Len48)
            .and_then(|okm| okm.fill(&mut out))
            .map_err(|_| CaError("HKDF expand failed".into()))?;
        if kernel::is_valid_p384_scalar(&out) {
            return Ok(out);
        }
    }
    Err(CaError("no valid P-384 scalar derived".into()))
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

/// The auto-mode CA for `secret` (module docs). Deterministic in its key
/// pair, subject and validity window.
pub fn derive_ca(secret: &[u8]) -> Result<Issuer, CaError> {
    use aws_lc_rs::signature::{ECDSA_P384_SHA384_ASN1_SIGNING, EcdsaKeyPair};
    let scalar = derive_ca_scalar(secret)?;
    let pair =
        EcdsaKeyPair::from_private_key_der(&ECDSA_P384_SHA384_ASN1_SIGNING, &sec1_der(&scalar))
            .map_err(|e| err("load derived CA key", e))?;
    let pkcs8 = pair
        .to_pkcs8v1()
        .map_err(|e| err("encode derived CA key", e))?;
    let key = KeyPair::from_pkcs8_der_and_sign_algo(
        &PrivatePkcs8KeyDer::from(pkcs8.as_ref()),
        &PKCS_ECDSA_P384_SHA384,
    )
    .map_err(|e| err("load derived CA key", e))?;
    let mut params = ca_params(
        AUTO_CA_COMMON_NAME,
        time::macros::datetime!(2025-01-01 0:00 UTC),
        time::macros::datetime!(2125-01-01 0:00 UTC),
    );
    // A serial derived from the public key keeps the certificate stable.
    let digest = <sha2::Sha384 as sha2::Digest>::digest(key.public_key_der());
    let mut serial = digest.get(..16).map(<[u8]>::to_vec).unwrap_or_default();
    if let Some(first) = serial.first_mut() {
        *first &= 0x7f;
    }
    params.serial_number = Some(SerialNumber::from_slice(&serial));
    let cert = params
        .self_signed(&key)
        .map_err(|e| err("self-sign derived CA", e))?;
    Ok(Issuer { cert, key })
}

/// A fresh auto-mode leaf for this node, signed by `ca`, valid from a few
/// minutes ago for [`AUTO_LEAF_LIFETIME`].
pub fn auto_leaf(
    ca: &Issuer,
    node_label: &str,
    now: OffsetDateTime,
) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>), CaError> {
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
  cluster-tls init  --out <dir>
      writes <dir>/ca.pem and <dir>/ca-key.pem (ECDSA P-384, mode 0600); refuses to overwrite
  cluster-tls issue --ca <dir> --node <name> --san <dns-or-ip>[,...] [--days 365] --out <dir>
      writes <dir>/<name>.pem and <dir>/<name>-key.pem signed by <dir>/ca.pem, then prints
      the NANOBPMN_CLUSTER_TLS_CERT/KEY/CA lines for the node

Certificates are ECDSA P-384 (CNSA 1.0). There is no P-256 option.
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
            check_flags(rest, &["--out"])?;
            let out = flag(rest, "--out")?.ok_or("init needs --out <dir>")?;
            cli_init(Path::new(out), now)
        }
        Some("issue") => {
            let rest = args.get(1..).unwrap_or_default();
            check_flags(rest, &["--ca", "--node", "--san", "--days", "--out"])?;
            let ca = flag(rest, "--ca")?.ok_or("issue needs --ca <dir>")?;
            let node = flag(rest, "--node")?.ok_or("issue needs --node <name>")?;
            let sans = flag(rest, "--san")?.ok_or("issue needs --san <dns-or-ip>[,...]")?;
            let days = match flag(rest, "--days")? {
                Some(d) => d
                    .parse::<i64>()
                    .ok()
                    .filter(|d| (1..=3650).contains(d))
                    .ok_or("--days must be a whole number between 1 and 3650")?,
                None => DEFAULT_ISSUE_DAYS,
            };
            let out = flag(rest, "--out")?.ok_or("issue needs --out <dir>")?;
            cli_issue(Path::new(ca), node, sans, days, Path::new(out), now)
        }
        Some("-h" | "--help" | "help") | None => Ok(CLI_USAGE.to_string()),
        Some(other) => Err(format!(
            "unknown cluster-tls command {other:?}\n{CLI_USAGE}"
        )),
    }
}

fn cli_init(out: &Path, now: OffsetDateTime) -> Result<String, String> {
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
    let key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).map_err(|e| e.to_string())?;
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
        "wrote {} and {} (ECDSA P-384). Keep ca-key.pem offline.",
        absolute(&ca_pem).display(),
        absolute(&key_pem).display()
    ))
}

fn cli_issue(
    ca_dir: &Path,
    node: &str,
    sans: &str,
    days: i64,
    out: &Path,
    now: OffsetDateTime,
) -> Result<String, String> {
    if node.is_empty()
        || !node
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        return Err("--node must be letters, digits, '-', '_' or '.'".into());
    }
    let sans: Vec<String> = sans
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if sans.is_empty() {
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
    if cert_curve(&ca_der).map_err(|e| e.to_string())? != KeyCurve::P384 {
        return Err(
            "the CA in ca.pem is not ECDSA P-384; create one with `cluster-tls init`".into(),
        );
    }
    // Every precondition is checked before any output is written.
    if cert_spki_der(&ca_der).map_err(|e| e.to_string())? != ca_key.public_key_der() {
        return Err("ca-key.pem does not match ca.pem (different key pair)".into());
    }
    let (ca_not_before, ca_not_after) = cert_validity(&ca_der).map_err(|e| e.to_string())?;
    if kernel::classify_expiry(now.unix_timestamp(), ca_not_before, ca_not_after, 0)
        == kernel::ExpiryClass::Expired
    {
        return Err("the CA in ca.pem is not valid now (expired or not yet valid)".into());
    }
    // Re-signing the CA's own parameters yields an issuer with the same
    // subject and key, so issued leaves chain to the on-disk ca.pem.
    let params = CertificateParams::from_ca_cert_pem(&ca_pem)
        .map_err(|e| format!("cannot load ca.pem: {e}"))?;
    let ca_cert = params
        .self_signed(&ca_key)
        .map_err(|e| format!("ca-key.pem does not match ca.pem: {e}"))?;
    let issuer = Issuer {
        cert: ca_cert,
        key: ca_key,
    };
    let mut not_after = now + time::Duration::days(days);
    if not_after.unix_timestamp() > ca_not_after {
        not_after = OffsetDateTime::from_unix_timestamp(ca_not_after).map_err(|e| e.to_string())?;
    }
    let (cert, key) = issuer
        .issue_leaf_pem(node, &sans, now - CLOCK_SKEW, not_after)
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
    Ok(format!(
        "NANOBPMN_CLUSTER_TLS_CERT={}\nNANOBPMN_CLUSTER_TLS_KEY={}\nNANOBPMN_CLUSTER_TLS_CA={}",
        absolute(&cert_path).display(),
        absolute(&key_path).display(),
        absolute(&ca_pem_path).display()
    ))
}

use rustls::pki_types::pem::PemObject as _;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derivation_is_deterministic_and_secret_bound() {
        let a = derive_ca(b"cluster-secret-one").unwrap();
        let b = derive_ca(b"cluster-secret-one").unwrap();
        let c = derive_ca(b"cluster-secret-two").unwrap();
        assert_eq!(
            a.key.public_key_der(),
            b.key.public_key_der(),
            "same secret, same CA key"
        );
        assert_ne!(
            a.key.public_key_der(),
            c.key.public_key_der(),
            "other secret, other CA"
        );
        assert_eq!(cert_curve(&a.cert_der()).unwrap(), KeyCurve::P384);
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
    }

    /// Cross-checked against an independent HKDF (Python `hmac`/`hashlib`).
    const KNOWN_ANSWER: &str = "c6a376c65a7570daf0fb1c245896e6894914f9dde4491b8741cddaec1456742c33865610648165fb7b848a53e2da019b";

    #[test]
    fn leaf_is_p384_and_short_lived() {
        let ca = derive_ca(b"s").unwrap();
        let now = OffsetDateTime::now_utc();
        let (cert, _) = auto_leaf(&ca, "0", now).unwrap();
        assert_eq!(cert_curve(&cert).unwrap(), KeyCurve::P384);
        let (nb, na) = cert_validity(&cert).unwrap();
        assert!(nb <= now.unix_timestamp());
        assert!(na - now.unix_timestamp() <= 7 * 86_400);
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
        assert_eq!(cert_curve(&leaf).unwrap(), KeyCurve::P384);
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
