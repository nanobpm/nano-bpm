//! Kani harness for the pure publication retry / delivery kernel (#2213).
//! See `formal/kani/README.md`.
use super::*;

/// Over every input:
/// - no false success: a publication whose id is still buffered here is
///   never published (it is ALREADY_EXISTS or a 409);
/// - no double delivery: a delivery already recorded for its message key is
///   never published or recorded again;
/// - a differing retry is a 409 mismatch, never a plain ALREADY_EXISTS, and
///   an identical one is never a mismatch;
/// - an expired delivery is never published.
#[kani::proof]
fn publication_decision_kernel_is_safe() {
    let f = PublicationFacts {
        buffers_here: kani::any(),
        message_id_present: kani::any(),
        message_key_present: kani::any(),
        retry_ttl_positive: kani::any(),
        buffered_existing: kani::any(),
        variables_equal: kani::any(),
        original_ttl_zero: kani::any(),
        ttl_equal: kani::any(),
        business_id_equal: kani::any(),
        delivery_expired: kani::any(),
        delivery_recorded: kani::any(),
    };
    let d = publication_decision(f);
    let publishes = matches!(
        d,
        PublicationDecision::Publish | PublicationDecision::PublishRecordingDelivery
    );
    let mismatch = matches!(
        d,
        PublicationDecision::RejectVariablesMismatch
            | PublicationDecision::RejectTimeToLiveMismatch
            | PublicationDecision::RejectBusinessIdMismatch
    );
    let buffered_dup = f.buffers_here && f.message_id_present && f.buffered_existing;
    // No false success.
    assert!(!(buffered_dup && publishes));
    // No double delivery.
    let delivered_dup =
        !f.buffers_here && f.message_id_present && f.message_key_present && f.delivery_recorded;
    assert!(!(delivered_dup && publishes));
    // A delivery is recorded only when keyed by id + message key off the
    // buffering partition.
    assert!(
        d != PublicationDecision::PublishRecordingDelivery
            || (!f.buffers_here && f.message_id_present && f.message_key_present)
    );
    // 409 on a differing retry; never on an identical one.
    let differs =
        !f.variables_equal || (!f.original_ttl_zero && (!f.ttl_equal || !f.business_id_equal));
    if buffered_dup {
        assert!(mismatch == differs);
        assert!(differs || d == PublicationDecision::RejectBuffered);
    } else {
        assert!(!mismatch);
    }
    // An expired delivery never publishes.
    assert!(!(!f.buffers_here && f.delivery_expired && publishes));
    kani::cover!(d == PublicationDecision::RejectVariablesMismatch);
    kani::cover!(d == PublicationDecision::RejectTimeToLiveMismatch);
    kani::cover!(d == PublicationDecision::RejectBusinessIdMismatch);
    kani::cover!(d == PublicationDecision::RejectBuffered);
    kani::cover!(d == PublicationDecision::RejectDelivered);
    kani::cover!(d == PublicationDecision::SkipExpired);
    kani::cover!(d == PublicationDecision::PublishRecordingDelivery);
    kani::cover!(d == PublicationDecision::Publish);
}
