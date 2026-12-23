//! When an idle led partition must propose an entry to record a one-way
//! capability latch (#1986). Pure: the tick in `main.rs` reads the latches and
//! probes the gates.

/// The one-way replicated capability latches (#1949, #2037) a partition
/// records on the first entry applied under an enabling envelope — or, used
/// as the second argument of [`capability_activation_due`], whether the
/// cluster-wide gate for each is open.
///
/// The `event-gateway-runtime-v1` latch (#2004) is deliberately NOT here: it
/// is recorded only when an event-based gateway activates under an enabling
/// envelope (`event_gateway_runtime_decision`), never by an idle entry, and
/// until then nothing depends on it — an idle activation entry could not
/// record it and would be re-proposed every tick (pinned by
/// `capability_gate_open_matches_what_an_idle_activation_entry_latches`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CapabilityLatches {
    pub(crate) remote_buffered_delivery: bool,
    pub(crate) message_correlation_ack_v2: bool,
    /// #4222: recorded as soon as the gate is first open, never deferred to
    /// the first ad-hoc completion, so a member restart around that
    /// completion cannot leave it unmarked and drop the container's outputs.
    pub(crate) adhoc_container_outputs: bool,
}

impl CapabilityLatches {
    pub(crate) fn all_recorded(self) -> bool {
        self.remote_buffered_delivery
            && self.message_correlation_ack_v2
            && self.adhoc_container_outputs
    }
}

/// Whether a led partition must propose an entry so a capability that just
/// became available is activated without waiting for a client command
/// (#1986): some gate is open whose latch is not yet recorded. Pure, so the
/// decision is tested apart from the async gate probes.
pub(crate) fn capability_activation_due(
    latches: CapabilityLatches,
    gates: CapabilityLatches,
) -> bool {
    (gates.remote_buffered_delivery && !latches.remote_buffered_delivery)
        || (gates.message_correlation_ack_v2 && !latches.message_correlation_ack_v2)
        || (gates.adhoc_container_outputs && !latches.adhoc_container_outputs)
}
