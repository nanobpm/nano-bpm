//! The buffered-publication retry / delivery decision as a pure kernel
//! (#2213, follow-up to #1943): what `Command::CorrelateMessage` does with a
//! publication given the durable facts about earlier publications of the same
//! `messageId` — reject a conflicting retry, answer ALREADY_EXISTS for a
//! duplicate, drop an expired delivery, or publish (recording a delivery).
//!
//! This module is the *decision* half; the *gathering* half (the live
//! buffered-message lookup by id, the payload comparison, the partition-0
//! delivery-record lookup) stays in `Engine::apply_command`. Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code"): plain `bool` inputs, a fieldless result, no panics.

/// The facts the decision is derived from, as the collector gathered them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct PublicationFacts {
    /// This partition owns `hash(correlation_key)`: it buffers (and dedups).
    pub buffers_here: bool,
    /// The publication carries a `messageId`.
    pub message_id_present: bool,
    /// The publication carries a pre-minted message key (a fan-out copy).
    pub message_key_present: bool,
    /// The retry's `timeToLive` is positive.
    pub retry_ttl_positive: bool,
    /// A live buffered message with the same name, correlation key and id
    /// exists on this partition.
    pub buffered_existing: bool,
    /// That buffered message's variables equal the retry's.
    pub variables_equal: bool,
    /// That buffered message was published with TTL 0.
    pub original_ttl_zero: bool,
    /// That buffered message's TTL equals the retry's.
    pub ttl_equal: bool,
    /// That buffered message's business id equals the retry's.
    pub business_id_equal: bool,
    /// The delivery carries an absolute deadline that has passed.
    pub delivery_expired: bool,
    /// A live delivery record exists for the carried message key.
    pub delivery_recorded: bool,
}

/// What to do with the publication.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PublicationDecision {
    /// 409: a retry changing the variables.
    RejectVariablesMismatch,
    /// 409: a retry changing the TTL.
    RejectTimeToLiveMismatch,
    /// 409: a retry changing the business id.
    RejectBusinessIdMismatch,
    /// ALREADY_EXISTS: the id is still buffered on this partition.
    RejectBuffered,
    /// ALREADY_EXISTS: this partition already took this delivery.
    RejectDelivered,
    /// An expired delivery: a no-op success, nothing correlates.
    SkipExpired,
    /// Publish without recording a delivery.
    Publish,
    /// Publish and record the delivery (at most once per message key).
    PublishRecordingDelivery,
}

/// The single canonical derivation of the publication decision.
pub fn publication_decision(f: PublicationFacts) -> PublicationDecision {
    if f.buffers_here && f.message_id_present && f.buffered_existing {
        if !f.variables_equal {
            return PublicationDecision::RejectVariablesMismatch;
        }
        if !f.original_ttl_zero {
            if !f.ttl_equal {
                return PublicationDecision::RejectTimeToLiveMismatch;
            }
            if !f.business_id_equal {
                return PublicationDecision::RejectBusinessIdMismatch;
            }
        }
        return PublicationDecision::RejectBuffered;
    }
    if !f.buffers_here && f.delivery_expired {
        return PublicationDecision::SkipExpired;
    }
    let delivery_keyed = !f.buffers_here && f.message_id_present && f.message_key_present;
    if delivery_keyed && f.delivery_recorded {
        return PublicationDecision::RejectDelivered;
    }
    if delivery_keyed && f.retry_ttl_positive {
        return PublicationDecision::PublishRecordingDelivery;
    }
    PublicationDecision::Publish
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
