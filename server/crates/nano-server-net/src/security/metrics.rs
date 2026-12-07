//! Authentication counters with bounded label cardinality (epic #2533).
//!
//! - `nanobpm_auth_success_total{provider, principal}`: one series per
//!   principal id, capped at [`MAX_PRINCIPAL_SERIES`]; later principals are
//!   counted under `principal="_other"`.
//! - `nanobpm_auth_failure_total{provider, reason}`: `reason` is the bounded
//!   [`AuthFailureReason`] set; providers are the configured chain.
//!
//! Rendered in the Prometheus text format by [`render`] and appended to the
//! gateway's `/metrics` body. Labels never carry a credential.

use std::sync::{LazyLock, Mutex};

use super::{AuthFailureReason, Principal};

/// Most distinct principal ids tracked individually.
pub const MAX_PRINCIPAL_SERIES: usize = 64;
/// Most distinct provider names tracked (the chain is short).
pub const MAX_PROVIDER_SERIES: usize = 16;
/// The label used once a cap is reached.
pub const OTHER: &str = "_other";

#[derive(Default)]
struct Counters {
    success: Vec<(String, String, u64)>,
    failure: Vec<(String, AuthFailureReason, u64)>,
}

static COUNTERS: LazyLock<Mutex<Counters>> = LazyLock::new(|| Mutex::new(Counters::default()));

fn capped(existing: usize, cap: usize, value: &str) -> String {
    if existing < cap {
        value.to_string()
    } else {
        OTHER.to_string()
    }
}

/// Counts one successful authentication.
pub fn record_success(principal: &Principal) {
    // Key on the qualified id: two issuers' `alice` are distinct principals.
    let mut c = COUNTERS.lock().unwrap_or_else(|e| e.into_inner());
    count_success(&mut c, principal);
}

fn count_success(c: &mut Counters, principal: &Principal) {
    let qid = principal.qualified_id();
    if let Some(e) = c
        .success
        .iter_mut()
        .find(|(p, id, _)| *p == principal.provider && *id == qid)
    {
        e.2 = e.2.saturating_add(1);
        return;
    }
    let provider = provider_label(c.success.iter().map(|e| e.0.as_str()), &principal.provider);
    let id = capped(c.success.len(), MAX_PRINCIPAL_SERIES, &qid);
    if let Some(e) = c
        .success
        .iter_mut()
        .find(|(p, i, _)| *p == provider && *i == id)
    {
        e.2 = e.2.saturating_add(1);
    } else {
        c.success.push((provider, id, 1));
    }
}

/// Counts one failed authentication.
pub fn record_failure(provider: &str, reason: AuthFailureReason) {
    let mut c = COUNTERS.lock().unwrap_or_else(|e| e.into_inner());
    let provider = provider_label(c.failure.iter().map(|e| e.0.as_str()), provider);
    if let Some(e) = c
        .failure
        .iter_mut()
        .find(|(p, r, _)| *p == provider && *r == reason)
    {
        e.2 = e.2.saturating_add(1);
    } else {
        c.failure.push((provider, reason, 1));
    }
}

/// The provider label for `provider`: an already-tracked provider keeps its
/// own name even once the cap is reached (only a *new* provider past the cap
/// folds into [`OTHER`]), so a known provider's counts are never misattributed.
fn provider_label<'a>(existing: impl Iterator<Item = &'a str>, provider: &str) -> String {
    let mut seen: Vec<&str> = Vec::new();
    for s in existing {
        if s == provider {
            return provider.to_string();
        }
        if !seen.contains(&s) {
            seen.push(s);
        }
    }
    capped(seen.len(), MAX_PROVIDER_SERIES, provider)
}

fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// The counters in the Prometheus text exposition format.
pub fn render() -> String {
    let c = COUNTERS.lock().unwrap_or_else(|e| e.into_inner());
    render_counters(&c)
}

fn render_counters(c: &Counters) -> String {
    let mut out = String::new();
    out.push_str(
        "# HELP nanobpm_auth_success_total Successful authentications by provider and principal (bounded).\n\
         # TYPE nanobpm_auth_success_total counter\n",
    );
    for (p, id, n) in &c.success {
        out.push_str(&format!(
            "nanobpm_auth_success_total{{provider=\"{}\",principal=\"{}\"}} {n}\n",
            escape(p),
            escape(id)
        ));
    }
    out.push_str(
        "# HELP nanobpm_auth_failure_total Failed authentications by provider and reason.\n\
         # TYPE nanobpm_auth_failure_total counter\n",
    );
    for (p, r, n) in &c.failure {
        out.push_str(&format!(
            "nanobpm_auth_failure_total{{provider=\"{}\",reason=\"{}\"}} {n}\n",
            escape(p),
            r.as_str()
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::PrincipalKind;

    #[test]
    fn known_provider_keeps_its_label_at_the_cap() {
        let mut existing: Vec<String> = (0..MAX_PROVIDER_SERIES).map(|i| format!("p{i}")).collect();
        existing.push(OTHER.to_string());
        let it = || existing.iter().map(String::as_str);
        assert_eq!(provider_label(it(), "p3"), "p3");
        assert_eq!(provider_label(it(), "new"), OTHER);
        assert_eq!(provider_label(std::iter::empty(), "new"), "new");
    }

    #[test]
    fn same_id_different_issuer_are_distinct_series() {
        let corp = Principal::new("alice", PrincipalKind::User, "oidc-dist-test")
            .with_namespace("oidc:corp");
        let partner = Principal::new("alice", PrincipalKind::User, "oidc-dist-test")
            .with_namespace("oidc:partner");
        // A fresh counter set: the global one is shared with other tests.
        let mut c = Counters::default();
        count_success(&mut c, &corp);
        count_success(&mut c, &partner);
        count_success(&mut c, &partner);
        let text = render_counters(&c);
        assert!(text.contains(
            "nanobpm_auth_success_total{provider=\"oidc-dist-test\",principal=\"oidc:corp:alice\"} 1"
        ));
        assert!(text.contains(
            "nanobpm_auth_success_total{provider=\"oidc-dist-test\",principal=\"oidc:partner:alice\"} 2"
        ));
    }

    #[test]
    fn principal_series_are_bounded() {
        for i in 0..(MAX_PRINCIPAL_SERIES * 3) {
            record_success(&Principal::new(
                format!("bounded-test-{i}"),
                PrincipalKind::Client,
                "metrics-test",
            ));
        }
        record_failure("metrics-test", AuthFailureReason::InvalidCredential);
        let text = render();
        let series = text
            .lines()
            .filter(|l| l.starts_with("nanobpm_auth_success_total{provider=\"metrics-test\""))
            .count();
        assert!(series <= MAX_PRINCIPAL_SERIES + 1, "{series}");
        assert!(text.contains("principal=\"_other\""));
        assert!(text.contains(
            "nanobpm_auth_failure_total{provider=\"metrics-test\",reason=\"invalid_credential\"}"
        ));
    }
}
