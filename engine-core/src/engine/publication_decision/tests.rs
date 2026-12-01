//! Equivalence of the extracted kernel with the pre-#2213 inline derivation
//! in `Engine::apply_command` (`Command::CorrelateMessage`), exhaustively.
use super::*;

/// The pre-extraction derivation, transcribed from the inline engine code
/// (#1943) over the same facts, including `buffered_retry_mismatch`'s order.
fn pre_extraction(f: PublicationFacts) -> PublicationDecision {
    let buffers_here = f.buffers_here;
    if buffers_here && f.message_id_present && f.buffered_existing {
        let mismatch = if !f.variables_equal {
            Some("variables")
        } else if f.original_ttl_zero {
            None
        } else if !f.ttl_equal {
            Some("timeToLive")
        } else if !f.business_id_equal {
            Some("businessId")
        } else {
            None
        };
        return match mismatch {
            Some("variables") => PublicationDecision::RejectVariablesMismatch,
            Some("timeToLive") => PublicationDecision::RejectTimeToLiveMismatch,
            Some(_) => PublicationDecision::RejectBusinessIdMismatch,
            None => PublicationDecision::RejectBuffered,
        };
    }
    if !buffers_here && f.delivery_expired {
        return PublicationDecision::SkipExpired;
    }
    let delivery_keyed = !buffers_here && f.message_id_present && f.message_key_present;
    let records_delivery = delivery_keyed && f.retry_ttl_positive;
    if delivery_keyed && f.delivery_recorded {
        return PublicationDecision::RejectDelivered;
    }
    if records_delivery {
        PublicationDecision::PublishRecordingDelivery
    } else {
        PublicationDecision::Publish
    }
}

pub(super) fn all_facts() -> Vec<PublicationFacts> {
    (0u32..(1 << 11))
        .map(|bits| {
            let b = |i: u32| bits & (1 << i) != 0;
            PublicationFacts {
                buffers_here: b(0),
                message_id_present: b(1),
                message_key_present: b(2),
                retry_ttl_positive: b(3),
                buffered_existing: b(4),
                variables_equal: b(5),
                original_ttl_zero: b(6),
                ttl_equal: b(7),
                business_id_equal: b(8),
                delivery_expired: b(9),
                delivery_recorded: b(10),
            }
        })
        .collect()
}

#[test]
fn kernel_matches_the_pre_extraction_derivation_exhaustively() {
    for facts in all_facts() {
        assert_eq!(
            publication_decision(facts),
            pre_extraction(facts),
            "{facts:?}"
        );
    }
}

#[test]
fn never_publishes_over_an_existing_publication() {
    for f in all_facts() {
        let d = publication_decision(f);
        let publishes = matches!(
            d,
            PublicationDecision::Publish | PublicationDecision::PublishRecordingDelivery
        );
        if f.buffers_here && f.message_id_present && f.buffered_existing {
            assert!(!publishes, "{f:?}");
        }
        if !f.buffers_here && f.message_id_present && f.message_key_present && f.delivery_recorded {
            assert!(!publishes, "{f:?}");
        }
    }
}
