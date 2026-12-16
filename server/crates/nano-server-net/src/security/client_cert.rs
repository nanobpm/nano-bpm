//! The `client-cert` provider (#2630): a client certificate verified at the
//! public listener's TLS handshake ([`crate::public_tls`], `[server.tls]
//! client-ca`) names the caller.
//!
//! The handshake has already checked the chain against the client CA, so this
//! provider only maps the verified leaf to a [`Principal`]: its id is the one
//! leaf field chosen by `[security.client-cert] identity` (`san-uri`, the
//! default, `san-dns` or `cn`), in the `cert` namespace, so an
//! `owner-type = "principal"` grant names it `cert:<identity>`.
//!
//! - No certificate (plaintext loopback, or a client that presented none
//!   under `client-auth = "optional"`): abstain, the next provider decides.
//! - A certificate whose chosen field is absent or ambiguous (more than one
//!   distinct value): reject. A verified certificate is a credential of this
//!   provider, so it never falls through to a weaker one.
//! - An unparseable leaf: reject as malformed.

use std::sync::Arc;

use x509_parser::extensions::GeneralName;
use x509_parser::prelude::{FromDer as _, X509Certificate};

use super::config::{CertIdentitySource, ClientCertSection};
use super::{
    AuthError, AuthFailureReason, AuthProvider, ConfigError, Principal, PrincipalKind,
    RequestParts, WatchedFileFactory,
};

/// The provider name.
pub const NAME: &str = "client-cert";
/// The identity namespace: a principal's qualified id is `cert:<identity>`.
pub const NAMESPACE: &str = "cert";

/// Maps a verified client certificate to a principal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientCertProvider {
    pub identity: CertIdentitySource,
    /// Explicitly trusted browser origins (the CORS allow-list). A browser can
    /// present a selected client certificate automatically on a cross-origin
    /// request (a WebSocket upgrade, which CORS does not protect), so a
    /// certificate is only accepted under the same browser-provenance rule as
    /// Basic ([`super::basic::browser_origin_permitted`]).
    pub allowed_origins: Vec<String>,
}

/// The plug-in seam. Always constructible (there is no file to load); the
/// listener-side precondition (a `client-ca`) is checked where the public TLS
/// settings are resolved ([`require_client_ca`]).
pub fn from_config(
    section: &ClientCertSection,
    _files: &WatchedFileFactory,
    allowed_origins: &[String],
) -> Result<Option<Arc<ClientCertProvider>>, ConfigError> {
    Ok(Some(Arc::new(ClientCertProvider {
        identity: section.identity.unwrap_or_default(),
        allowed_origins: allowed_origins.to_vec(),
    })))
}

/// Startup check: a chain listing `client-cert` needs the public listener to
/// verify client certificates, else the provider could never admit anyone.
pub fn require_client_ca(listed: bool, client_ca_configured: bool) -> Result<(), ConfigError> {
    if listed && !client_ca_configured {
        return Err(ConfigError::Invalid(
            "`security.providers` lists `client-cert`, but the public listener verifies no \
             client certificates: set `[server.tls] client-ca` (or NANOBPMN_TLS_CLIENT_CA)"
                .into(),
        ));
    }
    Ok(())
}

/// Why a leaf yields no identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityError {
    /// The DER does not parse as an X.509 certificate.
    Malformed,
    /// The chosen field is absent (or empty).
    Missing,
    /// The chosen field carries more than one distinct value.
    Ambiguous,
}

/// The principal id the leaf certificate `der` carries in `source`.
pub fn leaf_identity(der: &[u8], source: CertIdentitySource) -> Result<String, IdentityError> {
    let (_, cert) = X509Certificate::from_der(der).map_err(|_| IdentityError::Malformed)?;
    let mut values: Vec<String> = Vec::new();
    match source {
        CertIdentitySource::Cn => {
            for cn in cert.subject().iter_common_name() {
                let v = cn.as_str().map_err(|_| IdentityError::Malformed)?;
                values.push(v.to_string());
            }
        }
        CertIdentitySource::SanUri | CertIdentitySource::SanDns => {
            let san = cert
                .subject_alternative_name()
                .map_err(|_| IdentityError::Malformed)?;
            for name in san.iter().flat_map(|s| s.value.general_names.iter()) {
                match (source, name) {
                    (CertIdentitySource::SanUri, GeneralName::URI(v))
                    | (CertIdentitySource::SanDns, GeneralName::DNSName(v)) => {
                        values.push((*v).to_string());
                    }
                    _ => {}
                }
            }
        }
    }
    single_value(values)
}

/// Exactly one distinct non-empty value, else why not.
fn single_value(mut values: Vec<String>) -> Result<String, IdentityError> {
    values.retain(|v| !v.trim().is_empty());
    values.dedup();
    let mut it = values.into_iter();
    match (it.next(), it.next()) {
        (Some(v), None) => Ok(v),
        (None, _) => Err(IdentityError::Missing),
        (Some(_), Some(_)) => Err(IdentityError::Ambiguous),
    }
}

impl AuthProvider for ClientCertProvider {
    fn name(&self) -> &str {
        NAME
    }

    fn authenticate(&self, req: &RequestParts<'_>) -> Option<Result<Principal, AuthError>> {
        let der = req.client_cert?;
        if !super::basic::browser_origin_permitted(req, &self.allowed_origins) {
            return Some(Err(AuthError::new(
                NAME,
                AuthFailureReason::InvalidCredential,
            )));
        }
        Some(match leaf_identity(der, self.identity) {
            Ok(id) => Ok(Principal::new(id, PrincipalKind::Client, NAME).with_namespace(NAMESPACE)),
            Err(e) => {
                let reason = match e {
                    IdentityError::Malformed => AuthFailureReason::Malformed,
                    IdentityError::Missing | IdentityError::Ambiguous => {
                        AuthFailureReason::InvalidCredential
                    }
                };
                Err(AuthError::new(NAME, reason))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderMap;
    use rcgen::{CertificateParams, DnType, KeyPair, SanType};

    use super::*;

    fn cert(cn: Option<&str>, sans: Vec<SanType>) -> Vec<u8> {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        if let Some(cn) = cn {
            params.distinguished_name.push(DnType::CommonName, cn);
        }
        params.subject_alt_names = sans;
        let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        params.self_signed(&key).unwrap().der().to_vec()
    }

    fn uri(s: &str) -> SanType {
        SanType::URI(s.try_into().unwrap())
    }

    fn dns(s: &str) -> SanType {
        SanType::DnsName(s.try_into().unwrap())
    }

    fn auth(p: &ClientCertProvider, der: Option<&[u8]>) -> Option<Result<Principal, AuthError>> {
        let headers = HeaderMap::new();
        let mut req = RequestParts::new(&headers, None, "/v2/topology", None);
        if let Some(d) = der {
            req = req.with_client_cert(d);
        }
        p.authenticate(&req)
    }

    #[test]
    fn each_identity_source_reads_its_field() {
        let der = cert(
            Some("worker-cn"),
            vec![uri("spiffe://corp/worker"), dns("worker.corp")],
        );
        for (src, want) in [
            (CertIdentitySource::SanUri, "spiffe://corp/worker"),
            (CertIdentitySource::SanDns, "worker.corp"),
            (CertIdentitySource::Cn, "worker-cn"),
        ] {
            let p = auth(
                &ClientCertProvider {
                    identity: src,
                    ..Default::default()
                },
                Some(&der),
            )
            .unwrap()
            .unwrap();
            assert_eq!(p.id, want);
            assert_eq!(p.qualified_id(), format!("cert:{want}"));
            assert_eq!(p.kind, PrincipalKind::Client);
            assert_eq!(p.provider, NAME);
        }
    }

    #[test]
    fn cross_origin_browser_certificate_is_rejected() {
        let der = cert(None, vec![uri("spiffe://corp/worker")]);
        let p = ClientCertProvider {
            allowed_origins: vec!["https://app.example".into()],
            ..Default::default()
        };
        let run = |hs: &[(&'static str, &'static str)]| {
            let mut headers = HeaderMap::new();
            for (k, v) in hs {
                headers.insert(*k, v.parse().unwrap());
            }
            let req = RequestParts::new(&headers, None, "/falcon", None).with_client_cert(&der);
            p.authenticate(&req).unwrap()
        };
        let host = ("host", "engine.example:8080");
        // Untrusted cross-site origin: refused, never a fall-through.
        assert!(
            run(&[
                host,
                ("origin", "https://evil.example"),
                ("sec-fetch-site", "cross-site")
            ])
            .is_err()
        );
        assert!(run(&[host, ("origin", "https://evil.example")]).is_err());
        assert!(run(&[host, ("sec-fetch-site", "cross-site")]).is_err());
        // Allow-listed origin, same origin, and non-browser callers pass.
        assert!(
            run(&[
                host,
                ("origin", "https://app.example"),
                ("sec-fetch-site", "cross-site")
            ])
            .is_ok()
        );
        assert!(run(&[host, ("origin", "https://engine.example:8080")]).is_ok());
        assert!(run(&[host]).is_ok());
        // `*` is no trust grant.
        let any = ClientCertProvider {
            allowed_origins: vec!["*".into()],
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert("host", "engine.example:8080".parse().unwrap());
        headers.insert("origin", "https://evil.example".parse().unwrap());
        let req = RequestParts::new(&headers, None, "/falcon", None).with_client_cert(&der);
        assert!(any.authenticate(&req).unwrap().is_err());
    }

    #[test]
    fn no_certificate_abstains() {
        assert!(auth(&ClientCertProvider::default(), None).is_none());
    }

    #[test]
    fn missing_ambiguous_or_malformed_identity_rejects() {
        let p = ClientCertProvider::default();
        let no_uri = cert(Some("x"), vec![dns("a.corp")]);
        let two_uris = cert(None, vec![uri("spiffe://a"), uri("spiffe://b")]);
        for der in [&no_uri[..], &two_uris[..]] {
            let e = auth(&p, Some(der)).unwrap().unwrap_err();
            assert_eq!(e.reason, AuthFailureReason::InvalidCredential);
        }
        let e = auth(&p, Some(b"not a certificate")).unwrap().unwrap_err();
        assert_eq!(e.reason, AuthFailureReason::Malformed);
        let cn = ClientCertProvider {
            identity: CertIdentitySource::Cn,
            ..Default::default()
        };
        let e = auth(&cn, Some(&cert(None, vec![]))).unwrap().unwrap_err();
        assert_eq!(e.reason, AuthFailureReason::InvalidCredential);
    }

    #[test]
    fn a_reserved_id_is_refused_by_the_chain() {
        let der = cert(Some("loopback"), vec![]);
        let chain = super::super::ProviderChain::new(vec![Arc::new(ClientCertProvider {
            identity: CertIdentitySource::Cn,
            ..Default::default()
        })]);
        let headers = HeaderMap::new();
        let req = RequestParts::new(&headers, None, "/", None).with_client_cert(&der);
        assert!(matches!(
            chain.authenticate(&req),
            super::super::ChainOutcome::Rejected(_)
        ));
    }

    #[test]
    fn startup_requires_a_client_ca_when_listed() {
        assert!(require_client_ca(true, false).is_err());
        assert!(require_client_ca(true, true).is_ok());
        assert!(require_client_ca(false, false).is_ok());
    }
}
