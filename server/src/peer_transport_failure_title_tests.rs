use nano_server_raft::peer::PeerError;

use super::*;

/// A pre-send job-forward failure is the retryable 503 and must carry the
/// same canonical title as every other forwarded 503 (no title drift).
#[test]
fn pre_send_forward_failure_uses_canonical_unavailable_title() {
    for e in [PeerError::NotSent, PeerError::Connect("x".into())] {
        let p = peer_transport_failure(1, 2, &e, |p| p, |_| panic!("expected 503 path"));
        assert_eq!(p.status, ProblemKind::Unavailable.status());
        assert_eq!(p.title, ProblemKind::Unavailable.title());
    }
}
