use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::HeaderMap;
use jsonwebtoken::{EncodingKey, Header};
use serde_json::json;

use super::*;

fn b64url(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..=chunk.len() {
            out.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

/// An ES256 signing key and its public JWK.
struct Key {
    enc: EncodingKey,
    jwk: Jwk,
}

impl Key {
    fn new(kid: &str) -> Self {
        let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
        let raw = kp.public_key_raw();
        assert_eq!(raw.len(), 65);
        let jwk: Jwk = serde_json::from_value(json!({
            "kty": "EC", "crv": "P-256", "kid": kid, "use": "sig", "alg": "ES256",
            "x": b64url(&raw[1..33]), "y": b64url(&raw[33..65]),
        }))
        .unwrap();
        Self {
            enc: EncodingKey::from_ec_pem(kp.serialize_pem().as_bytes()).unwrap(),
            jwk,
        }
    }

    fn kid(&self) -> &str {
        self.jwk.common.key_id.as_deref().unwrap()
    }

    fn sign(&self, claims: &serde_json::Value) -> String {
        let mut h = Header::new(Algorithm::ES256);
        h.kid = Some(self.kid().to_string());
        jsonwebtoken::encode(&h, claims, &self.enc).unwrap()
    }
}

/// A key source serving a mutable set and counting fetches.
#[derive(Clone)]
struct Fixed {
    keys: Arc<Mutex<Vec<Jwk>>>,
    hits: Arc<AtomicUsize>,
}

impl Fixed {
    fn new(keys: Vec<Jwk>) -> Self {
        Self {
            keys: Arc::new(Mutex::new(keys)),
            hits: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

impl JwksSource for Fixed {
    fn fetch(&self) -> Result<JwkSet, String> {
        self.hits.fetch_add(1, Ordering::SeqCst);
        Ok(JwkSet {
            keys: self.keys.lock().unwrap().clone(),
        })
    }
}

fn section(name: &str, issuer: &str) -> OidcIssuerSection {
    OidcIssuerSection {
        name: name.into(),
        issuer: issuer.into(),
        audiences: vec!["nano-api".into()],
        client_id_claim: None,
        groups_claim: None,
        username_claim: None,
        prefer_username_claim: None,
        jwks_uri: None,
        additional_jwks_uris: vec![],
        console_login: None,
    }
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

const ISS_A: &str = "https://idp-a.example";
const ISS_B: &str = "https://idp-b.example/realms/x";

fn claims(iss: &str) -> serde_json::Value {
    json!({"iss": iss, "aud": "nano-api", "sub": "svc-1", "azp": "orders-worker",
           "exp": now() + 300, "iat": now()})
}

fn one_issuer(key: &Key) -> (OidcProvider, Fixed) {
    let src = Fixed::new(vec![key.jwk.clone()]);
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src.clone()))]);
    (p, src)
}

fn reason(r: Option<Result<Principal, AuthError>>) -> AuthFailureReason {
    r.expect("recognised").expect_err("rejected").reason
}

#[test]
fn absent_section_is_none_and_present_section_builds() {
    let f = WatchedFileFactory::default();
    assert!(from_config(&[], &f).unwrap().is_none());
    let p = from_config(&[section("a", ISS_A), section("b", ISS_B)], &f).unwrap();
    assert!(p.is_some());
}

#[test]
fn duplicate_or_empty_issuer_is_invalid() {
    let f = WatchedFileFactory::default();
    assert!(matches!(
        from_config(&[section("a", ISS_A), section("b", ISS_A)], &f),
        Err(ConfigError::Invalid(_))
    ));
    assert!(matches!(
        from_config(&[section("a", " ")], &f),
        Err(ConfigError::Invalid(_))
    ));
}

#[test]
fn valid_client_credentials_token_maps_to_client() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let pr = p
        .authenticate_token(&key.sign(&claims(ISS_A)))
        .unwrap()
        .unwrap();
    assert_eq!(pr.id, "orders-worker");
    assert_eq!(pr.kind, PrincipalKind::Client);
    assert_eq!(pr.provider, NAME);
    assert_eq!(pr.claims.get("sub"), Some(&json!("svc-1")));
}

#[test]
fn non_jwt_and_unknown_issuer_abstain() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    assert!(p.authenticate_token("opaque-static-token-123").is_none());
    assert!(p.authenticate_token("a.b.c").is_none());
    assert!(
        p.authenticate_token(&key.sign(&claims("https://other.example")))
            .is_none()
    );
    assert_eq!(src.hits(), 0, "abstaining never fetches keys");
}

#[test]
fn authenticate_reads_the_bearer_header() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let mut h = HeaderMap::new();
    let req = RequestParts::new(&h, None, "/v2/topology", None);
    assert!(p.authenticate(&req).is_none(), "no header -> None");
    h.insert(
        axum::http::header::AUTHORIZATION,
        format!("Bearer {}", key.sign(&claims(ISS_A)))
            .parse()
            .unwrap(),
    );
    let req = RequestParts::new(&h, None, "/v2/topology", None);
    assert!(p.authenticate(&req).unwrap().is_ok());
    h.insert(
        axum::http::header::AUTHORIZATION,
        "Basic dXNlcjpwYXNz".parse().unwrap(),
    );
    let req = RequestParts::new(&h, None, "/v2/topology", None);
    assert!(p.authenticate(&req).is_none(), "Basic -> None");
}

#[test]
fn expired_token_is_rejected_beyond_leeway_only() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let mut c = claims(ISS_A);
    c["exp"] = json!(now() - LEEWAY_SECS - 60);
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&c))),
        AuthFailureReason::Expired
    );
    c["exp"] = json!(now() - 5);
    assert!(p.authenticate_token(&key.sign(&c)).unwrap().is_ok());
    let mut c = claims(ISS_A);
    c["nbf"] = json!(now() + LEEWAY_SECS + 60);
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&c))),
        AuthFailureReason::Expired
    );
}

#[test]
fn wrong_audience_is_rejected() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let mut c = claims(ISS_A);
    c["aud"] = json!("someone-else");
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&c))),
        AuthFailureReason::WrongAudience
    );
    c["aud"] = json!(["someone-else", "nano-api"]);
    assert!(p.authenticate_token(&key.sign(&c)).unwrap().is_ok());
}

#[test]
fn bad_signature_is_rejected() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let mut imposter = Key::new("k1");
    imposter.jwk = key.jwk.clone();
    assert_eq!(
        reason(p.authenticate_token(&imposter.sign(&claims(ISS_A)))),
        AuthFailureReason::InvalidCredential
    );
}

#[test]
fn none_and_hmac_algorithms_are_rejected() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    let mut h = Header::new(Algorithm::HS256);
    h.kid = Some("k1".into());
    let hs = jsonwebtoken::encode(&h, &claims(ISS_A), &EncodingKey::from_secret(b"k")).unwrap();
    assert_eq!(
        reason(p.authenticate_token(&hs)),
        AuthFailureReason::InvalidCredential
    );
    // alg=none: hand-built, empty signature.
    let es = key.sign(&claims(ISS_A));
    let payload = es.split('.').nth(1).unwrap();
    let none = format!("{}.{payload}.", b64url(br#"{"alg":"none","typ":"JWT"}"#));
    let r = p.authenticate_token(&none);
    assert!(
        !matches!(r, Some(Ok(_))),
        "alg=none must never authenticate"
    );
    assert_eq!(src.hits(), 0, "symmetric/none never reach key lookup");
}

#[test]
fn unknown_kid_refetches_exactly_once_rate_limited() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    assert!(
        p.authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    assert_eq!(src.hits(), 1, "cold cache fetch");
    assert!(
        p.authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    assert_eq!(src.hits(), 1, "cached");

    let rogue = Key::new("k-unknown");
    let t = rogue.sign(&claims(ISS_A));
    assert_eq!(
        reason(p.authenticate_token(&t)),
        AuthFailureReason::UnknownKey
    );
    assert_eq!(src.hits(), 2, "one refetch on unknown kid");
    assert_eq!(
        reason(p.authenticate_token(&t)),
        AuthFailureReason::UnknownKey
    );
    assert_eq!(src.hits(), 2, "refetch is rate limited");
}

#[test]
fn rotated_key_is_picked_up_by_the_refetch() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    assert!(
        p.authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    let next = Key::new("k2");
    src.keys.lock().unwrap().push(next.jwk.clone());
    assert!(
        p.authenticate_token(&next.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    assert_eq!(src.hits(), 2);
}

#[test]
fn unavailable_jwks_is_a_rejection() {
    struct Down;
    impl JwksSource for Down {
        fn fetch(&self) -> Result<JwkSet, String> {
            Err("connection refused".into())
        }
    }
    let key = Key::new("k1");
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(Down))]);
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&claims(ISS_A)))),
        AuthFailureReason::Unavailable
    );
}

#[test]
fn two_issuers_each_use_their_own_keys_and_mapping() {
    let ka = Key::new("a1");
    let kb = Key::new("b1");
    let mut sb = section("b", ISS_B);
    sb.audiences = vec!["account".into()];
    sb.username_claim = Some("preferred_username".into());
    sb.prefer_username_claim = Some(true);
    sb.groups_claim = Some("groups".into());
    let p = OidcProvider::with_sources(vec![
        (
            section("a", ISS_A),
            Box::new(Fixed::new(vec![ka.jwk.clone()])),
        ),
        (sb, Box::new(Fixed::new(vec![kb.jwk.clone()]))),
    ]);

    let a = p
        .authenticate_token(&ka.sign(&claims(ISS_A)))
        .unwrap()
        .unwrap();
    assert_eq!(
        (a.id.as_str(), a.kind),
        ("orders-worker", PrincipalKind::Client)
    );

    let b_claims = json!({"iss": ISS_B, "aud": "account", "sub": "u-42", "azp": "console",
        "preferred_username": "demo", "groups": ["ops", "dev"], "exp": now() + 300});
    let b = p.authenticate_token(&kb.sign(&b_claims)).unwrap().unwrap();
    assert_eq!((b.id.as_str(), b.kind), ("demo", PrincipalKind::User));
    assert_eq!(b.groups, vec!["ops".to_string(), "dev".to_string()]);
    assert!(b.groups_claim_present);
    // #2829: an explicit empty groups claim is present; an absent one is not.
    let empty = json!({"iss": ISS_B, "aud": "account", "sub": "u-42", "azp": "console",
        "preferred_username": "demo", "groups": [], "exp": now() + 300});
    let e = p.authenticate_token(&kb.sign(&empty)).unwrap().unwrap();
    assert!(e.groups.is_empty());
    assert!(e.groups_claim_present);
    let absent = json!({"iss": ISS_B, "aud": "account", "sub": "u-42", "azp": "console",
        "preferred_username": "demo", "exp": now() + 300});
    let n = p.authenticate_token(&kb.sign(&absent)).unwrap().unwrap();
    assert!(!n.groups_claim_present);

    // Issuer B's key does not verify a token claiming issuer A.
    assert_eq!(
        reason(p.authenticate_token(&kb.sign(&claims(ISS_A)))),
        AuthFailureReason::UnknownKey
    );
    // Issuer A's audience does not apply to issuer B.
    assert_eq!(
        reason(
            p.authenticate_token(&kb.sign(&json!({"iss": ISS_B, "aud": "nano-api",
            "preferred_username": "demo", "exp": now() + 300})))
        ),
        AuthFailureReason::WrongAudience
    );
}

#[test]
fn token_without_identity_claims_is_rejected() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let c = json!({"iss": ISS_A, "aud": "nano-api", "exp": now() + 300});
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&c))),
        AuthFailureReason::InvalidCredential
    );
}

#[test]
fn user_token_without_client_id_maps_to_user() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let c = json!({"iss": ISS_A, "aud": "nano-api", "sub": "alice", "exp": now() + 300});
    let pr = p.authenticate_token(&key.sign(&c)).unwrap().unwrap();
    assert_eq!((pr.id.as_str(), pr.kind), ("alice", PrincipalKind::User));
}

#[test]
fn debug_output_never_contains_key_material() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let t = key.sign(&claims(ISS_A));
    let _ = p.authenticate_token(&t);
    let dbg = format!("{p:?}");
    assert!(!dbg.contains(&t));
    assert!(dbg.contains(ISS_A));
}

/// A source that fails after its first `ok` successful fetches, counting calls.
#[derive(Clone)]
struct Flaky {
    inner: Fixed,
    ok: usize,
}

impl JwksSource for Flaky {
    fn fetch(&self) -> Result<JwkSet, String> {
        let set = self.inner.fetch()?;
        if self.inner.hits() > self.ok {
            return Err("connection refused".into());
        }
        Ok(set)
    }
}

#[test]
fn down_idp_cold_cache_backs_off_instead_of_fetching_per_request() {
    let key = Key::new("k1");
    let src = Flaky {
        inner: Fixed::new(vec![key.jwk.clone()]),
        ok: 0,
    };
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src.clone()))]);
    for _ in 0..5 {
        assert_eq!(
            reason(p.authenticate_token(&key.sign(&claims(ISS_A)))),
            AuthFailureReason::Unavailable
        );
    }
    assert_eq!(
        src.inner.hits(),
        1,
        "failed fetch is retried at most once per interval"
    );
}

#[test]
fn down_idp_after_ttl_serves_stale_keys_with_bounded_fetches() {
    let key = Key::new("k1");
    let src = Flaky {
        inner: Fixed::new(vec![key.jwk.clone()]),
        ok: 1,
    };
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src.clone()))]);
    assert!(
        p.authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    let Some(past) = std::time::Instant::now().checked_sub(CACHE_TTL + Duration::from_secs(1))
    else {
        return; // host uptime shorter than the TTL: cannot age the cache
    };
    p.issuers[0].cache.lock().unwrap().fetched_at = Some(past);
    for _ in 0..5 {
        assert!(
            p.authenticate_token(&key.sign(&claims(ISS_A)))
                .unwrap()
                .is_ok(),
            "stale keys served"
        );
    }
    assert_eq!(src.inner.hits(), 2, "one failed refresh, then back-off");
}

#[test]
fn down_idp_beyond_grace_stops_trusting_stale_keys() {
    let key = Key::new("k1");
    let src = Flaky {
        inner: Fixed::new(vec![key.jwk.clone()]),
        ok: 1,
    };
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src.clone()))]);
    assert!(
        p.authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .is_ok()
    );
    let Some(past) =
        std::time::Instant::now().checked_sub(CACHE_TTL + STALE_KEY_GRACE + Duration::from_secs(1))
    else {
        return; // host uptime shorter than TTL + grace: cannot age the cache
    };
    p.issuers[0].cache.lock().unwrap().fetched_at = Some(past);
    for _ in 0..3 {
        let err = p
            .authenticate_token(&key.sign(&claims(ISS_A)))
            .unwrap()
            .expect_err("keys past the grace period must not be trusted");
        assert_eq!(err.reason, AuthFailureReason::Unavailable);
    }
}

#[test]
fn non_https_urls_are_rejected_at_config_except_loopback() {
    let f = WatchedFileFactory::default();
    let bad = |mut s: OidcIssuerSection| {
        s.name = "x".into();
        matches!(from_config(&[s], &f), Err(ConfigError::Invalid(_)))
    };
    assert!(bad(section("a", "http://idp.example")));
    let mut s = section("a", ISS_A);
    s.jwks_uri = Some("http://idp.example/jwks".into());
    assert!(bad(s));
    let mut s = section("a", ISS_A);
    s.additional_jwks_uris = vec!["http://idp.example/more".into()];
    assert!(bad(s));
    assert!(bad(section("a", "ftp://idp.example")));
    for ok in [
        "http://127.0.0.1:8080",
        "http://localhost:1",
        "http://[::1]:9",
    ] {
        assert!(from_config(&[section("a", ok)], &f).is_ok(), "{ok}");
    }
}

#[test]
fn discovered_http_jwks_uri_is_refused() {
    let src = HttpJwksSource {
        issuer: ISS_A.into(),
        jwks_uri: Some("http://idp.example/jwks".into()),
        additional: vec![],
    };
    let e = src.fetch().unwrap_err();
    assert!(e.contains("not an HTTPS URL"), "{e}");
}

#[test]
fn missing_or_null_audience_is_rejected_when_audiences_configured() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let mut c = claims(ISS_A);
    c.as_object_mut().unwrap().remove("aud");
    assert!(matches!(p.authenticate_token(&key.sign(&c)), Some(Err(_))));
    c["aud"] = serde_json::Value::Null;
    assert!(matches!(p.authenticate_token(&key.sign(&c)), Some(Err(_))));
    c["aud"] = json!(["other", "nano-api"]);
    assert!(p.authenticate_token(&key.sign(&c)).unwrap().is_ok());
}

#[test]
fn unsigned_token_from_configured_issuer_is_rejected_not_passed_on() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    let es = key.sign(&claims(ISS_A));
    let payload = es.split('.').nth(1).unwrap();
    for h in [&br#"{"alg":"none","typ":"JWT"}"#[..], b"not json"] {
        let t = format!("{}.{payload}.", b64url(h));
        assert_eq!(
            reason(p.authenticate_token(&t)),
            AuthFailureReason::InvalidCredential
        );
    }
    assert_eq!(src.hits(), 0);
}

#[test]
fn cold_or_stale_fetch_miss_rate_limits_the_next_refetch() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    let rogue = Key::new("k-unknown").sign(&claims(ISS_A));
    for _ in 0..3 {
        assert_eq!(
            reason(p.authenticate_token(&rogue)),
            AuthFailureReason::UnknownKey
        );
    }
    assert_eq!(src.hits(), 1, "cold fetch counts as the refetch");
    let Some(past) = std::time::Instant::now().checked_sub(CACHE_TTL + Duration::from_secs(1))
    else {
        return;
    };
    p.issuers[0].cache.lock().unwrap().fetched_at = Some(past);
    p.issuers[0].cache.lock().unwrap().last_refetch = Some(past);
    for _ in 0..3 {
        assert_eq!(
            reason(p.authenticate_token(&rogue)),
            AuthFailureReason::UnknownKey
        );
    }
    assert_eq!(src.hits(), 2, "stale fetch counts as the refetch");
}

/// A source whose fetch blocks for a while.
struct Slow(Fixed, Arc<AtomicUsize>);
impl JwksSource for Slow {
    fn fetch(&self) -> Result<JwkSet, String> {
        self.1.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(600));
        self.0.fetch()
    }
}

#[test]
fn concurrent_waiters_on_a_slow_fetch_do_not_stall_the_runtime() {
    let key = Key::new("k1");
    let started = Arc::new(AtomicUsize::new(0));
    let p = Arc::new(OidcProvider::with_sources(vec![(
        section("a", ISS_A),
        Box::new(Slow(Fixed::new(vec![key.jwk.clone()]), started.clone())),
    )]));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ticks = rt.block_on(async {
        let t = key.sign(&claims(ISS_A));
        let mut auths = Vec::new();
        for _ in 0..3 {
            let (p, t) = (p.clone(), t.clone());
            auths.push(tokio::spawn(async move {
                assert!(p.authenticate_token(&t).unwrap().is_ok());
            }));
        }
        // Let the first fetch start and the others queue on the cache lock.
        while started.load(Ordering::SeqCst) == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(50));
        let start = Instant::now();
        let ticker = tokio::spawn(async move {
            let mut n = 0u32;
            while start.elapsed() < Duration::from_millis(400) {
                tokio::time::sleep(Duration::from_millis(10)).await;
                n += 1;
            }
            n
        });
        let n = ticker.await.unwrap();
        for a in auths {
            a.await.unwrap();
        }
        n
    });
    assert!(ticks >= 10, "runtime stalled: only {ticks} ticks");
}

#[test]
fn discovery_issuer_must_match_the_configured_issuer() {
    let iss = "https://idp-a.example";
    let ok = json!({"issuer": iss, "jwks_uri": "https://idp-a.example/keys"});
    assert_eq!(
        jwks_uri_from_discovery(&ok, iss).unwrap(),
        "https://idp-a.example/keys"
    );
    for bad in [
        json!({"issuer": "https://other.example", "jwks_uri": "https://other.example/keys"}),
        json!({"issuer": "https://idp-a.example/", "jwks_uri": "https://idp-a.example/keys"}),
        json!({"jwks_uri": "https://idp-a.example/keys"}),
        json!({"issuer": null, "jwks_uri": "https://idp-a.example/keys"}),
        json!({"issuer": iss}),
        json!({"issuer": iss, "jwks_uri": 7}),
    ] {
        assert!(jwks_uri_from_discovery(&bad, iss).is_err(), "{bad}");
    }
}

#[test]
fn keys_whose_usage_disallows_verification_are_refused() {
    for (extra, ok) in [
        (json!({"use": "enc"}), false),
        (json!({"key_ops": ["encrypt"]}), false),
        (json!({"key_ops": ["sign"]}), false),
        (json!({"key_ops": []}), false),
        (json!({"use": "enc", "key_ops": ["verify"]}), false),
        (json!({"use": "sig"}), true),
        (json!({"key_ops": ["verify"]}), true),
        (json!({}), true),
    ] {
        let key = Key::new("k1");
        let mut v = serde_json::to_value(&key.jwk).unwrap();
        let o = v.as_object_mut().unwrap();
        o.remove("use");
        o.remove("alg");
        for (k, x) in extra.as_object().unwrap() {
            o.insert(k.clone(), x.clone());
        }
        let jwk: Jwk = serde_json::from_value(v).unwrap();
        let src = Fixed::new(vec![jwk]);
        let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src))]);
        let r = p.authenticate_token(&key.sign(&claims(ISS_A))).unwrap();
        assert_eq!(r.is_ok(), ok, "{extra}");
    }
}

#[test]
fn malformed_nbf_is_rejected_and_fractional_nbf_is_honoured() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let future = now() + LEEWAY_SECS + 600;
    for bad in [
        json!(future.to_string()),
        json!(null),
        json!(-1),
        json!(1e30),
        json!(true),
        json!([future]),
    ] {
        let mut c = claims(ISS_A);
        c["nbf"] = bad.clone();
        assert!(
            p.authenticate_token(&key.sign(&c))
                .unwrap_or_else(|| panic!("{bad} abstained"))
                .is_err(),
            "{bad}"
        );
    }
    let mut c = claims(ISS_A);
    c["nbf"] = json!(future as f64 + 0.5);
    assert_eq!(
        reason(p.authenticate_token(&key.sign(&c))),
        AuthFailureReason::Expired
    );
    c["nbf"] = json!(now() as f64 - 10.5);
    assert!(p.authenticate_token(&key.sign(&c)).unwrap().is_ok());
    let mut c = claims(ISS_A);
    c.as_object_mut().unwrap().remove("nbf");
    assert!(p.authenticate_token(&key.sign(&c)).unwrap().is_ok());
}

#[test]
fn merged_sources_sharing_a_kid_try_every_candidate() {
    // Two JWKS sources publish different keys under the same `kid`.
    let first = Key::new("shared");
    let second = Key::new("shared");
    let src = Fixed::new(vec![first.jwk.clone(), second.jwk.clone()]);
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src))]);
    for k in [&first, &second] {
        let r = p.authenticate_token(&k.sign(&claims(ISS_A)));
        assert!(matches!(r, Some(Ok(_))), "{r:?}");
    }
    // A token signed by neither still fails on its signature.
    let other = Key::new("shared");
    assert_eq!(
        reason(p.authenticate_token(&other.sign(&claims(ISS_A)))),
        reason_for(&jsonwebtoken::errors::ErrorKind::InvalidSignature)
    );
}

#[test]
fn a_same_kid_key_of_another_family_does_not_stop_the_search() {
    // An RSA key with no `alg`, listed first under the kid of the real EC key.
    let rsa: Jwk = serde_json::from_value(json!({
        "kty": "RSA", "kid": "shared", "use": "sig",
        "n": b64url(&[0xC3; 256]), "e": "AQAB",
    }))
    .unwrap();
    let ec = Key::new("shared");
    let src = Fixed::new(vec![rsa, ec.jwk.clone()]);
    let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src))]);
    let r = p.authenticate_token(&ec.sign(&claims(ISS_A)));
    assert!(matches!(r, Some(Ok(_))), "{r:?}");
}

#[test]
fn unsupported_keys_in_a_jwks_are_skipped_not_fatal() {
    let key = Key::new("k1");
    let doc = json!({"keys": [
        {"kty": "RSA", "kid": "enc", "use": "enc", "alg": "ECDH-ES+A999KW", "n": "AQAB", "e": "AQAB"},
        {"kty": "OKP-unknown", "kid": "weird"},
        serde_json::to_value(&key.jwk).unwrap(),
    ]});
    let keys = parse_jwks(&doc).unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].common.key_id.as_deref(), Some("k1"));
    assert!(parse_jwks(&json!({"nokeys": []})).is_err());
    assert!(parse_jwks(&json!({"keys": {}})).is_err());
}

/// Fetch diagnostics never carry URL credentials (userinfo, query, fragment):
/// they are logged verbatim on a failed JWKS refresh.
#[test]
fn fetch_errors_redact_url_credentials() {
    let leaks = |e: &str| e.contains("s3cret") || e.contains("tok3n") || e.contains("frag");
    // Discovery (issuer) and explicit JWKS URIs, both on a closed loopback port
    // so the fetch fails with a reqwest error that would carry the URL.
    let urls = [
        "http://user:s3cret@127.0.0.1:1/realm?token=tok3n#frag",
        "https://user:s3cret@127.0.0.1:1/jwks?token=tok3n#frag",
    ];
    for u in urls {
        let src = HttpJwksSource {
            issuer: u.to_string(),
            jwks_uri: None,
            additional: vec![],
        };
        let e = src.fetch().expect_err("unreachable");
        assert!(!leaks(&e), "discovery error leaks: {e}");
        let src = HttpJwksSource {
            issuer: "https://idp.example".to_string(),
            jwks_uri: Some(u.to_string()),
            additional: vec![],
        };
        let e = src.fetch().expect_err("unreachable");
        assert!(!leaks(&e), "jwks error leaks: {e}");
    }
    let e = HttpJwksSource {
        issuer: "https://idp.example".to_string(),
        jwks_uri: Some("ftp://user:s3cret@idp.example/jwks?token=tok3n".to_string()),
        additional: vec![],
    }
    .fetch()
    .expect_err("insecure");
    assert!(!leaks(&e), "insecure-url error leaks: {e}");
    assert_eq!(
        redact_url("https://u:s3cret@idp.example:8443/a/b?token=tok3n#frag"),
        "https://idp.example:8443/a/b"
    );
    assert_eq!(redact_url("not a url s3cret"), "<invalid url>");
}

#[test]
fn config_errors_redact_url_credentials() {
    let mut s = section("a", "http://user:s3cret@idp.example/?token=tok3n");
    s.jwks_uri = None;
    let f = WatchedFileFactory::default();
    let Err(cfg_err) = from_config(&[s], &f) else {
        panic!("insecure issuer accepted");
    };
    let msg = format!("{cfg_err:?}");
    assert!(!msg.contains("s3cret") && !msg.contains("tok3n"), "{msg}");

    // Duplicate-issuer error: a secure issuer configured twice.
    let dup = "https://user:s3cret@idp.example/x?token=tok3n";
    let Err(cfg_err) = from_config(&[section("a", dup), section("b", dup)], &f) else {
        panic!("duplicate issuer accepted");
    };
    let msg = format!("{cfg_err:?}");
    assert!(msg.contains("configured twice"), "{msg}");
    assert!(!msg.contains("s3cret") && !msg.contains("tok3n"), "{msg}");
}

/// Serves fixed JSON bodies by request path on a loopback port (plain HTTP is
/// accepted for loopback), answering 404 for unknown paths. Returns the base
/// URL; the server thread lives for the rest of the test process.
fn serve_json(routes: impl FnOnce(&str) -> Vec<(&'static str, serde_json::Value)>) -> String {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let routes = routes(&base);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            if reader.read_line(&mut line).is_err() {
                continue;
            }
            let path = line.split_whitespace().nth(1).unwrap_or("").to_string();
            loop {
                let mut h = String::new();
                if reader.read_line(&mut h).unwrap_or(0) == 0 || h == "\r\n" {
                    break;
                }
            }
            let resp = match routes.iter().find(|(p, _)| *p == path) {
                Some((_, body)) => {
                    let b = body.to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    )
                }
                None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string(),
            };
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    base
}

fn jwks_of(keys: &[&Key]) -> serde_json::Value {
    json!({ "keys": keys.iter().map(|k| serde_json::to_value(&k.jwk).unwrap()).collect::<Vec<_>>() })
}

/// The real HTTP source fetches discovery, the discovered JWKS and every
/// `additional-jwks-uris` entry, and merges all of their keys.
#[test]
fn http_source_merges_discovered_and_additional_jwks() {
    let (a, b, c) = (Key::new("k-a"), Key::new("k-b"), Key::new("k-c"));
    let (ja, jb, jc) = (jwks_of(&[&a]), jwks_of(&[&b]), jwks_of(&[&c]));
    let base = serve_json(|base| {
        vec![
            (
                "/.well-known/openid-configuration",
                json!({ "issuer": base, "jwks_uri": format!("{base}/jwks") }),
            ),
            ("/jwks", ja),
            ("/more1", jb),
            ("/more2", jc),
        ]
    });
    let src = HttpJwksSource {
        issuer: base.clone(),
        jwks_uri: None,
        additional: vec![format!("{base}/more1"), format!("{base}/more2")],
    };
    let set = src.fetch().expect("all sources up");
    let mut kids: Vec<_> = set
        .keys
        .iter()
        .filter_map(|k| k.common.key_id.clone())
        .collect();
    kids.sort();
    assert_eq!(kids, ["k-a", "k-b", "k-c"]);
}

/// One unreachable or non-HTTPS additional JWKS URI fails the whole fetch,
/// so the provider keeps its cached keys (or backs off on a cold cache)
/// instead of silently trusting a partial key set.
#[test]
fn http_source_fails_closed_when_an_additional_jwks_fails() {
    let a = Key::new("k-a");
    let base = serve_json(|_| vec![("/jwks", jwks_of(&[&a]))]);
    for bad in [
        format!("{base}/missing"),
        "http://idp.example/more".to_string(),
    ] {
        let src = HttpJwksSource {
            issuer: base.clone(),
            jwks_uri: Some(format!("{base}/jwks")),
            additional: vec![bad.clone()],
        };
        assert!(src.fetch().is_err(), "{bad}");
    }
}

/// Test-only RSA-2048 key (generated for this fixture, never used elsewhere):
/// `rcgen` on `ring` cannot generate RSA keys, so the RS*/PS* paths use a
/// fixed PKCS#8 key with its matching public modulus.
const RSA_TEST_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDDii+kXrank/bG
qGi1G8eFMfjOcV9eQBA3OAe5sfa/59npy321DBK9ARJV+hI7u7jTIvhVjDL8QFx5
Ly2NNDsktHsbsrU2MfVNd0EWiIh9lCpX7Pxg/IIxWWJR2YvISzyrcPs4UiBHotOi
U6XyLC8l089AM7ljs8WY/AGjry5ZwFjb+pnfsi0d5EET6BScOznC8CThGJye5aUU
KdveDkZXVFmPqH+GgfoyrOkcYgUrPIeNbSkSB379+tspXb8kaF5Z1CXiSZLdIVIM
LUcPvRR7fVESK73bKwWSABy9afD1xcqmT8iVQPz2c+cDsuYEI2EfaOFS/toXEyIn
X4NCgtkPAgMBAAECggEAIeyVe2TbN5OaGrkZAWLCaL9UtSxCKW3f4lScMoFHl9+3
lLIzKvffQF8xOS1bgHV/CVJl1yGtrsnTwUqIEplfMW0GdrW4bqCYOEpaRniFhZPx
DLQWzRTB2aHyRtUBRUyYR/4f95N3+jWrldwBTFSSEXP/3tmabkvAGlyOREGePv+r
oVuGP3eUGHcTrLbAZlVSan8SeYvQ920jLAZsOlJv6x+lSmhtIF9Ls0SeC/ZUoYzy
o7Njl0ETkTuxiBkFo0LbO3sL7J1m8kLDd5ZA7nqZCTmTdgau5AcI5Q+jv0dHalry
Zw7ohwRx+cqt9pTkmjRpvtF4MiuLz0QO6cAGiwgjMQKBgQD+ufwsM2l6Khry7L0o
/Ib1xxsnPfzN6ib1Ve6vkvul1OxJrjSJuu3ThlZZTauGGTZRlX37VfYVLLVC3dmn
f/GFQ+bFWXMNGu/1nkD8On0M0XxvyFvBmp3Tl5GlTGzl9XO4YKuIf1ZZXtzWgMfi
01BRYfN9AsuFXQOspNdXt52/KwKBgQDEhHM/RNoohtSa2FqsSUBW5pbICV3yNRSL
9mTGmNNxgdS2RKmDIP4bW5c9yxoXUnkI99f1boKOpUsd0OJ7mrn6T490zlXsqVek
siaj+jsh68eV3uf3U+qdA6aaDKMCxNOnJMjepAMF+qSf0ORdxJe2R/2tXH/txKVF
vI4ylq17rQKBgQC6StcMlIUdnVGcPFuTcCxb78QCDSmohwj7AF/R9FMq0vAEau1t
lVJ+Eo9wPIenSSUawZQjjpisn8fpIUsfX0kJx8Esr+CewwafwZ+RWE1AZKz3K7c/
fo7SwtT36U7zV3HMdJa++zHxppkoH4MQdq8U9egXk0W5QW+AggYj1tv9hQKBgQCr
4AgIEwkXHu29zHJpctux5ZWEuSSQnTouO77iL3HnOZ04GQ+FH4r/lHjP094q/bfc
TyBziUboycrL9hDP+ICmW4VlrL1b8rQz2JiRHF8xiM0T2FRbbeqpjzLcUycTWeCf
tD129E2sog3vtTy2giYKiCZnxJoi87V1K7fWqRBsNQKBgHTypV/T1K/HJPBS9h4J
TTnAwhIeOgwLrBJMpmKWLoygL/RQoBSMa2kcvc5MIPGo6a72gUhqKy+PV0t3oAtE
XGOPn6JcDzHYoHK2clHX17zGYLARQqkWPVNtKmOSAFBUb3rga3KokgdTRlDpCpwg
UWWO+fsrEguuDstyrg+D0t2S
-----END PRIVATE KEY-----
";
const RSA_TEST_N: &str = "w4ovpF62p5P2xqhotRvHhTH4znFfXkAQNzgHubH2v-fZ6ct9tQwSvQESVfoSO7u40yL4VYwy_EBceS8tjTQ7JLR7G7K1NjH1TXdBFoiIfZQqV-z8YPyCMVliUdmLyEs8q3D7OFIgR6LTolOl8iwvJdPPQDO5Y7PFmPwBo68uWcBY2_qZ37ItHeRBE-gUnDs5wvAk4RicnuWlFCnb3g5GV1RZj6h_hoH6MqzpHGIFKzyHjW0pEgd-_frbKV2_JGheWdQl4kmS3SFSDC1HD70Ue31REiu92ysFkgAcvWnw9cXKpk_IlUD89nPnA7LmBCNhH2jhUv7aFxMiJ1-DQoLZDw";

/// A signing key of any supported family, with its public JWK (no `alg`, so
/// the same RSA key can sign both RS* and PS* tokens).
fn key_for(alg: Algorithm, kid: &str) -> (EncodingKey, Jwk) {
    let (enc, jwk) = match alg {
        Algorithm::ES384 => {
            let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
            let raw = kp.public_key_raw();
            assert_eq!(raw.len(), 97);
            (
                EncodingKey::from_ec_pem(kp.serialize_pem().as_bytes()).unwrap(),
                json!({"kty": "EC", "crv": "P-384",
                       "x": b64url(&raw[1..49]), "y": b64url(&raw[49..97])}),
            )
        }
        Algorithm::EdDSA => {
            let kp = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
            (
                EncodingKey::from_ed_pem(kp.serialize_pem().as_bytes()).unwrap(),
                json!({"kty": "OKP", "crv": "Ed25519", "x": b64url(kp.public_key_raw())}),
            )
        }
        _ => (
            EncodingKey::from_rsa_pem(RSA_TEST_PEM.as_bytes()).unwrap(),
            json!({"kty": "RSA", "n": RSA_TEST_N, "e": "AQAB"}),
        ),
    };
    let mut jwk = jwk;
    jwk["kid"] = json!(kid);
    jwk["use"] = json!("sig");
    (enc, serde_json::from_value(jwk).unwrap())
}

#[test]
fn every_supported_asymmetric_algorithm_authenticates_a_valid_token() {
    for alg in [
        Algorithm::RS256,
        Algorithm::RS384,
        Algorithm::RS512,
        Algorithm::PS256,
        Algorithm::PS384,
        Algorithm::PS512,
        Algorithm::ES384,
        Algorithm::EdDSA,
    ] {
        assert!(is_asymmetric(alg), "{alg:?}");
        let (enc, jwk) = key_for(alg, "k-alg");
        let src = Fixed::new(vec![jwk]);
        let p = OidcProvider::with_sources(vec![(section("a", ISS_A), Box::new(src))]);
        let mut h = Header::new(alg);
        h.kid = Some("k-alg".into());
        let tok = jsonwebtoken::encode(&h, &claims(ISS_A), &enc).unwrap();
        let pr = p
            .authenticate_token(&tok)
            .unwrap()
            .unwrap_or_else(|e| panic!("{alg:?} rejected: {e:?}"));
        assert_eq!(pr.id, "orders-worker", "{alg:?}");

        // The same token with a tampered signature is rejected for every family.
        // Flip a character in the *middle* of the signature segment: the last
        // base64url char of RSA/Ed25519 signatures carries padding bits, so
        // flipping it may only fail base64 decoding and never reach signature
        // verification.
        let sig_start = tok.rfind('.').unwrap() + 1;
        let mid = sig_start + (tok.len() - sig_start) / 2;
        let mut bytes = tok.clone().into_bytes();
        bytes[mid] = if bytes[mid] == b'A' { b'B' } else { b'A' };
        let bad = String::from_utf8(bytes).unwrap();
        assert_ne!(bad, tok);
        let r = p.authenticate_token(&bad);
        assert!(
            matches!(r, Some(Err(_))),
            "{alg:?} accepted a bad signature"
        );
    }
}

/// `claims` routes without verifying: it never fetches keys, and agrees
/// with `authenticate` on which tokens this provider decides.
#[test]
fn claims_routes_without_verifying() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    let req = |token: &str| {
        let mut h = HeaderMap::new();
        h.insert("authorization", format!("Bearer {token}").parse().unwrap());
        h
    };
    let mine = req(&key.sign(&claims(ISS_A)));
    let other = req(&key.sign(&claims(ISS_B)));
    let opaque = req("not-a-jwt");
    for (h, expect) in [(&mine, true), (&other, false), (&opaque, false)] {
        let parts = RequestParts::new(h, None, "/", None);
        assert_eq!(p.claims(&parts), expect);
        // A claimed token may block on the key cache or a JWKS fetch, so it
        // must take the gate's bounded admission path.
        assert_eq!(p.is_expensive(&parts), expect);
    }
    assert_eq!(src.hits(), 0, "claims must not verify");
    for (h, expect) in [(&mine, true), (&other, false), (&opaque, false)] {
        let parts = RequestParts::new(h, None, "/", None);
        assert_eq!(p.authenticate(&parts).is_some(), expect);
    }
}

/// The gate runs expensive checks on the blocking pool; verifying a claimed
/// token there (where the key fetch's `block_in_place` runs) must work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claimed_tokens_verify_on_the_blocking_pool() {
    let key = Key::new("k1");
    let (p, src) = one_issuer(&key);
    let tok = key.sign(&claims(ISS_A));
    let r = tokio::task::spawn_blocking(move || p.authenticate_token(&tok))
        .await
        .unwrap();
    assert!(matches!(r, Some(Ok(_))), "{r:?}");
    assert_eq!(src.hits(), 1);
}

/// GHSA-h395-gr6q-cpjc (CVE-2026-25537): jsonwebtoken < 10.3 treated a
/// registered claim of the wrong JSON type as absent, so an `exp` sent as a
/// string skipped the expiry check entirely. Guard the whole defect class:
/// `exp`, `nbf`, `aud` and `iss` of an unexpected type must never authenticate.
#[test]
fn registered_claims_of_the_wrong_json_type_are_rejected() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let expired = now() - LEEWAY_SECS - 600;
    let future = now() + LEEWAY_SECS + 600;
    let cases: Vec<(&str, serde_json::Value)> = vec![
        // The advisory's case: a long-expired token whose `exp` is a string.
        ("exp", json!(expired.to_string())),
        ("exp", json!(future.to_string())),
        ("exp", json!(true)),
        ("exp", json!([future])),
        ("exp", json!({"v": future})),
        ("exp", json!(null)),
        ("nbf", json!(future.to_string())),
        ("nbf", json!({"v": future})),
        ("aud", json!(42)),
        ("aud", json!(true)),
        ("aud", json!({"aud": "nano-api"})),
        ("aud", json!([42])),
        ("aud", json!([{"aud": "nano-api"}])),
        ("iss", json!([ISS_A])),
    ];
    for (claim, bad) in cases {
        let mut c = claims(ISS_A);
        c[claim] = bad.clone();
        let r = p.authenticate_token(&key.sign(&c));
        assert!(
            !matches!(r, Some(Ok(_))),
            "`{claim}` = {bad} must not authenticate"
        );
    }
}

/// The advisory's case at the library layer of our validator: the
/// `Validation` this issuer builds must itself reject a registered claim of
/// the wrong JSON type. jsonwebtoken 9.x parsed such a claim as "absent" and
/// skipped its check (only our own `check_nbf` / `audience_ok` re-checks
/// caught it); 10.3+ rejects it in `decode`.
#[test]
fn library_validation_rejects_registered_claims_of_the_wrong_json_type() {
    let key = Key::new("k1");
    let (p, _) = one_issuer(&key);
    let issuer = &p.issuers[0];
    let decoding = DecodingKey::from_jwk(&key.jwk).unwrap();
    let v = issuer.validation(Algorithm::ES256, &issuer.audiences);
    let future = now() + LEEWAY_SECS + 600;
    for (claim, bad) in [
        ("nbf", json!(future.to_string())),
        ("nbf", json!([future])),
        ("exp", json!((now() - LEEWAY_SECS - 600).to_string())),
        ("aud", json!(42)),
    ] {
        let mut c = claims(ISS_A);
        c[claim] = bad.clone();
        assert!(
            jsonwebtoken::decode::<Claims>(&key.sign(&c), &decoding, &v).is_err(),
            "`{claim}` = {bad} must be rejected by the library validation"
        );
    }
    assert!(jsonwebtoken::decode::<Claims>(&key.sign(&claims(ISS_A)), &decoding, &v).is_ok());
}

/// #2706: a console login whose ID token lacks the configured
/// `username-claim` is refused rather than silently mapped by `sub`, which
/// would name a different identity than the bearer path in the same
/// `oidc:<name>` namespace.
#[test]
fn login_without_the_configured_username_claim_is_refused_not_mapped_by_sub() {
    let mut s = section("a", ISS_A);
    s.username_claim = Some("preferred_username".into());
    let p = OidcProvider::with_sources(vec![(s, Box::new(Fixed::new(Vec::new())))]);
    let issuer = &p.issuers[0];
    let without: Claims = serde_json::from_value(json!({"sub": "u-1"})).unwrap();
    assert_eq!(
        issuer.map_login_user(without).unwrap_err().reason,
        AuthFailureReason::InvalidCredential
    );
    let with: Claims =
        serde_json::from_value(json!({"sub": "u-1", "preferred_username": "demo"})).unwrap();
    assert_eq!(issuer.map_login_user(with).unwrap().id, "demo");
    // The default claim is `sub`.
    let d = OidcProvider::with_sources(vec![(
        section("a", ISS_A),
        Box::new(Fixed::new(Vec::new())),
    )]);
    let sub_only: Claims = serde_json::from_value(json!({"sub": "u-1"})).unwrap();
    assert_eq!(d.issuers[0].map_login_user(sub_only).unwrap().id, "u-1");
}
