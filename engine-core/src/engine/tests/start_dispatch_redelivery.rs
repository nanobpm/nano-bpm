//! Durable redelivery of cross-partition start dispatches (#2404): a keyed
//! `StartInstanceDispatched` stays in the sender's replicated
//! `pending_start_dispatches` until the target acknowledges its delivery, so a
//! sender restart before delivery re-drives the start instead of losing it
//! (and leaving a message-start correlation key locked).
use super::*;

fn def() -> crate::model::ProcessDefinition {
    ProcessBuilder::new("p")
        .message_start_event("ms", "go")
        .service_task("work", "w")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .unwrap()
}

fn publish(key: &str) -> Command {
    Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: "go".into(),
        correlation_key: key.into(),
        variables: BTreeMap::new(),
        business_id: None,
        message_key: None,
        time_to_live: Some(0),
        message_id: None,
        deadline: None,
    }
}

/// Sender partition 0 and target partition 1 of a two-partition cluster,
/// with the deployment replicated to the target, and the first keyed
/// dispatch the sender routed to partition 1 (with all sender events).
fn dispatched() -> (Engine, Engine, Vec<Event>, Event) {
    let (sender, target, log, _, dispatch) = dispatched_with_target_log();
    (sender, target, log, dispatch)
}

/// [`dispatched`], plus the target's committed log (the deployment install),
/// so a test can rebuild the target as a new leader would.
fn dispatched_with_target_log() -> (Engine, Engine, Vec<Event>, Vec<Event>, Event) {
    dispatched_under(true)
}

/// [`dispatched_with_target_log`] with both partitions under the replicated
/// `start-dispatch-ack-v1` envelope `ack` (#2404): `true` once every cluster
/// member runs the protocol, `false` in a mixed-version cluster.
fn dispatched_under(ack: bool) -> (Engine, Engine, Vec<Event>, Vec<Event>, Event) {
    dispatched_under_each(ack, ack)
}

/// [`dispatched_under`] with the sender and target envelopes set
/// independently: partitions activate the protocol on their own (#2404).
fn dispatched_under_each(
    sender_ack: bool,
    target_ack: bool,
) -> (Engine, Engine, Vec<Event>, Vec<Event>, Event) {
    let ack = sender_ack;
    let mut sender = Engine::with_partition(0);
    sender.set_num_partitions(2);
    sender.set_start_dispatch_ack(ack);
    let mut log = sender.apply_command(Command::DeployProcess(def())).unwrap();
    let mut target = Engine::with_partition(1);
    target.set_num_partitions(2);
    target.set_start_dispatch_ack(target_ack);
    let target_log = target
        .apply_command(Command::InstallDeployment {
            events: log.clone(),
            stage: Default::default(),
            fragment: None,
        })
        .unwrap();
    for i in 0..4 {
        let events = sender
            .apply_command_at(publish(&format!("k{i}")), 1_000)
            .unwrap();
        log.extend(events.iter().cloned());
        if let Some(e) = events.iter().find(|e| {
            matches!(e, Event::StartInstanceDispatched { target_partition: 1, delivery_key, .. } if *delivery_key != 0)
        }) {
            let e = e.clone();
            return (sender, target, log, target_log, e);
        }
    }
    panic!("no publish dispatched a keyed start to partition 1");
}

/// The command the host routes for a routable event (mirrors the server's
/// `route_event` for the two events this protocol uses).
fn routed(event: &Event) -> Command {
    match event.clone() {
        Event::StartInstanceDispatched {
            process_id,
            start_element_id,
            variables,
            tags,
            business_id,
            message_start,
            delivery_key,
            source_definition_key,
            ack_protocol,
            ..
        } => Command::DispatchStartInstance {
            process_id,
            start_element_id,
            variables,
            tags,
            business_id,
            message_start,
            delivery_key,
            source_definition_key,
            ack_protocol,
        },
        Event::StartInstanceDispatchDelivered {
            delivery_key,
            partition,
        } => Command::AcknowledgeStartInstanceDispatch {
            delivery_key,
            partition,
        },
        other => panic!("not a start-dispatch routing event: {other:?}"),
    }
}

fn delivery_key_of(event: &Event) -> Key {
    match event {
        Event::StartInstanceDispatched { delivery_key, .. } => *delivery_key,
        _ => unreachable!(),
    }
}

fn instances(engine: &Engine) -> usize {
    engine.state().instances.len()
}

/// The regression (#2404): the sender restarts (replay of its journal, and a
/// snapshot restore) BEFORE the dispatch was delivered. The recovered sender
/// still holds the exact dispatch, so the host re-drives it and the target
/// mints the instance; the target's receipt then clears it on the sender.
#[test]
fn undelivered_dispatch_survives_a_sender_restart_and_is_redelivered() {
    let (sender, mut target, log, dispatch) = dispatched();
    let dk = delivery_key_of(&dispatch);
    assert_eq!(sender.pending_start_dispatches(), vec![dispatch.clone()]);

    // Restart before delivery: the in-memory routing pump is gone.
    let mut replayed = Engine::replay(log);
    replayed.set_num_partitions(2);
    assert_eq!(replayed.pending_start_dispatches(), vec![dispatch.clone()]);
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(sender.snapshot());
        assert_eq!(restored.pending_start_dispatches(), vec![dispatch.clone()]);
        let json = serde_json::to_string(&sender.snapshot()).unwrap();
        let decoded = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
        assert_eq!(decoded.pending_start_dispatches(), vec![dispatch.clone()]);
    }
    drop(sender);
    let mut sender = replayed;

    // Re-drive from the recovered sender's durable state.
    let redriven = sender.pending_start_dispatches();
    assert_eq!(instances(&target), 0);
    let delivered = target.apply_command(routed(&redriven[0])).unwrap();
    assert_eq!(
        instances(&target),
        1,
        "the start is not lost: {delivered:?}"
    );
    let receipt = delivered
        .iter()
        .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
        .expect("the target acknowledges the delivery");
    assert!(receipt.is_routable());
    assert_eq!(receipt.owning_partition(), 1);
    assert_eq!(
        crate::partition_of(dk),
        0,
        "the receipt routes to the sender"
    );

    let acked = sender.apply_command(routed(receipt)).unwrap();
    assert_eq!(
        acked,
        vec![Event::StartInstanceDispatchAcknowledged {
            delivery_key: dk,
            partition: 1,
            low_watermark: sender.peek_next_key(),
        }]
    );
    assert!(sender.pending_start_dispatches().is_empty());
    // A duplicate receipt is answered again (the target re-drives it until
    // its pin settles) without changing the sender's state.
    assert_eq!(sender.apply_command(routed(receipt)).unwrap(), acked);
    assert!(sender.pending_start_dispatches().is_empty());
}

/// A re-delivery of an already-delivered dispatch (its receipt was lost)
/// mints no second instance but re-acknowledges, so the sender stops
/// re-driving it.
#[test]
fn redelivered_dispatch_is_deduplicated_and_reacknowledged() {
    let (mut sender, mut target, _, dispatch) = dispatched();
    let dk = delivery_key_of(&dispatch);
    target.apply_command(routed(&dispatch)).unwrap();
    // The first receipt is lost; the sender re-drives.
    let again = target.apply_command(routed(&dispatch)).unwrap();
    assert_eq!(instances(&target), 1, "no second instance: {again:?}");
    assert_eq!(
        again,
        vec![Event::StartInstanceDispatchDelivered {
            delivery_key: dk,
            partition: 1,
        }]
    );
    sender.apply_command(routed(&again[0])).unwrap();
    assert!(sender.pending_start_dispatches().is_empty());
}

/// An unkeyed (pre-#1497) dispatch has no recipient dedup, so re-driving it
/// could mint twice: it is never retained.
#[test]
fn unkeyed_dispatch_is_not_retained() {
    let mut legacy = dispatched().3;
    if let Event::StartInstanceDispatched { delivery_key, .. } = &mut legacy {
        *delivery_key = 0;
    }
    let replayed = Engine::replay(vec![legacy]);
    assert!(replayed.pending_start_dispatches().is_empty());
}

/// Routes the sender's acknowledgement back to the target (mirrors the
/// server's `route_event`).
fn settle(event: &Event) -> Command {
    match event {
        Event::StartInstanceDispatchAcknowledged {
            delivery_key,
            low_watermark,
            ..
        } => Command::SettleStartInstanceDispatch {
            delivery_key: *delivery_key,
            low_watermark: *low_watermark,
        },
        other => panic!("not a start-dispatch acknowledgement: {other:?}"),
    }
}

/// Adversarial review of #2404: the sender re-drives a pending dispatch until
/// it sees the target's receipt, so the target's dedup entry must outlive
/// ledger eviction until the sender has acknowledged. Otherwise a lost
/// receipt plus enough later deliveries to evict the settled entry lets the
/// re-drive mint a second process instance.
#[test]
fn unacknowledged_dispatch_dedup_survives_ledger_eviction() {
    let (_sender, mut target, _, dispatch) = dispatched();
    target.apply_command(routed(&dispatch)).unwrap();
    // The receipt is lost and the ledger evicts every settled entry.
    target.state.routed_deliveries.set_cap(0);
    let again = target.apply_command(routed(&dispatch)).unwrap();
    assert_eq!(instances(&target), 1, "no second instance: {again:?}");
}

/// The full handshake unpins the target's entry: receipt → sender ack →
/// target settlement. A lost acknowledgement is recovered by the target
/// re-driving its receipt, which the sender answers even once the dispatch
/// is no longer pending.
#[test]
fn sender_acknowledgement_settles_the_targets_dedup_entry() {
    let (mut sender, mut target, _, dispatch) = dispatched();
    let dk = delivery_key_of(&dispatch);
    let delivered = target.apply_command(routed(&dispatch)).unwrap();
    let receipt = delivered
        .iter()
        .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
        .unwrap()
        .clone();
    assert_eq!(
        target.pending_start_dispatch_receipts(),
        vec![receipt.clone()]
    );

    // The first acknowledgement is lost.
    let lost = sender.apply_command(routed(&receipt)).unwrap();
    assert_eq!(
        lost,
        vec![Event::StartInstanceDispatchAcknowledged {
            delivery_key: dk,
            partition: 1,
            low_watermark: sender.peek_next_key(),
        }]
    );
    assert!(lost[0].is_routable());
    assert_eq!(lost[0].owning_partition(), 0);
    assert!(sender.pending_start_dispatches().is_empty());

    // The target re-drives its receipt; the sender answers again.
    let redriven = target.pending_start_dispatch_receipts();
    assert_eq!(redriven, vec![receipt]);
    let ack = sender.apply_command(routed(&redriven[0])).unwrap();
    assert_eq!(ack, lost);
    let settled = target.apply_command(settle(&ack[0])).unwrap();
    assert_eq!(
        settled,
        vec![Event::StartInstanceDispatchSettled {
            delivery_key: dk,
            partition: 1,
            low_watermark: sender.peek_next_key(),
        }]
    );
    assert_eq!(settled[0].owning_partition(), 1);
    assert!(target.pending_start_dispatch_receipts().is_empty());
    // A duplicate settlement is a no-op.
    assert!(target.apply_command(settle(&ack[0])).unwrap().is_empty());
    // Settled, the entry is an ordinary, cap-bounded dedup entry again.
    target.state.routed_deliveries.set_cap(0);
    assert!(!target.state.routed_deliveries.contains(dk));
}

/// The pin is replicated state: a replayed or snapshot-restored target still
/// holds it.
#[test]
fn unacknowledged_dispatch_pin_survives_target_restart() {
    let (_sender, mut target, _, dispatch) = dispatched();
    let mut log = Vec::new();
    log.extend(target.apply_command(routed(&dispatch)).unwrap());
    let receipts = target.pending_start_dispatch_receipts();
    assert_eq!(receipts.len(), 1);
    #[cfg(feature = "serde")]
    {
        let json = serde_json::to_string(&target.snapshot()).unwrap();
        let mut decoded = Engine::from_snapshot(serde_json::from_str(&json).unwrap());
        decoded.state.routed_deliveries.set_cap(0);
        assert_eq!(decoded.pending_start_dispatch_receipts(), receipts);
    }
    let mut replayed = Engine::replay(log);
    replayed.state.routed_deliveries.set_cap(0);
    let replayed_receipts: Vec<Key> = replayed
        .state
        .routed_deliveries
        .unacknowledged_start_dispatches()
        .collect();
    assert_eq!(replayed_receipts, vec![delivery_key_of(&dispatch)]);
}

/// r4786571174: a keyed dispatch from a sender that predates the
/// acknowledgement protocol (`ack_protocol: false`, the serde default of an
/// older frame) was never acknowledged, so replay must not retain it: it may
/// already be delivered, and re-driving it after the target's ledger evicted
/// its dedup entry would mint a second instance.
#[test]
fn legacy_keyed_dispatch_is_not_retained_on_replay() {
    let (_, _, log, mut legacy) = dispatched();
    assert!(matches!(
        legacy,
        Event::StartInstanceDispatched {
            ack_protocol: true,
            ..
        }
    ));
    if let Event::StartInstanceDispatched { ack_protocol, .. } = &mut legacy {
        *ack_protocol = false;
    }
    let mut journal: Vec<Event> = log
        .into_iter()
        .filter(|e| !matches!(e, Event::StartInstanceDispatched { .. }))
        .collect();
    journal.push(legacy);
    let replayed = Engine::replay(journal);
    assert!(replayed.pending_start_dispatches().is_empty());
}

/// r4786571419: the acknowledgement is recorded on the SENDER (which minted
/// the delivery key), so an untagged-journal split must assign it there, not
/// to its target `partition` nor to partition 0 — including for a nonzero
/// sender.
#[test]
fn acknowledgement_is_owned_by_a_nonzero_sender() {
    let mut sender = Engine::with_partition(1);
    sender.set_num_partitions(2);
    let delivery_key = (0..8)
        .map(|_| sender.mint_key())
        .last()
        .expect("minted a key");
    assert_eq!(crate::state::partition_of(delivery_key), 1);
    let ack = Event::StartInstanceDispatchAcknowledged {
        delivery_key,
        partition: 0,
        low_watermark: 0,
    };
    assert_eq!(ack.owning_partition(), 1);
}

/// r4788183702: a retained dispatch minted on a nonzero sender must be split
/// to that sender on untagged-journal recovery (its delivery key proves it),
/// so its pending entry is restored where receipts acknowledge it.
#[test]
fn dispatch_is_owned_by_a_nonzero_sender() {
    let delivery_key = crate::state::compose_key(1, 7);
    let dispatched = Event::StartInstanceDispatched {
        process_id: "p".into(),
        start_element_id: "s".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        target_partition: 0,
        message_start: None,
        delivery_key,
        source_definition_key: 0,
        ack_protocol: true,
    };
    assert_eq!(dispatched.owning_partition(), 1);
}

/// Failover (#2404 review): the sender's leader is lost after the dispatch
/// committed but before any acknowledgement arrived (the receipt was in
/// flight, or delivery never happened). A new leader rebuilt from the
/// replicated log re-drives the dispatch, and the target mints exactly one
/// instance whether or not the first delivery landed.
#[test]
fn sender_leader_loss_between_dispatch_and_ack_neither_loses_nor_duplicates() {
    for first_delivery_landed in [false, true] {
        let (old_leader, mut target, log, dispatch) = dispatched();
        let dk = delivery_key_of(&dispatch);
        if first_delivery_landed {
            // Delivered, but the receipt dies with the old leader.
            target.apply_command(routed(&dispatch)).unwrap();
        }
        drop(old_leader);

        // The new leader holds only the committed log.
        let mut new_leader = Engine::replay_partition(0, log);
        new_leader.set_num_partitions(2);
        let pending = new_leader.pending_start_dispatches();
        assert_eq!(pending, vec![dispatch.clone()], "the start is not lost");

        let delivered = target.apply_command(routed(&pending[0])).unwrap();
        assert_eq!(
            instances(&target),
            1,
            "exactly one instance (first delivery landed: {first_delivery_landed})"
        );
        let receipt = delivered
            .iter()
            .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
            .expect("the target acknowledges");
        new_leader.apply_command(routed(receipt)).unwrap();
        assert!(new_leader.pending_start_dispatches().is_empty());
        assert_eq!(crate::partition_of(dk), 0);
    }
}

/// Failover on the target (#2404 review): the target applied the start, then
/// lost its leader before the receipt reached the sender. The sender re-drives
/// to the target's new leader, rebuilt from the target's committed log, and
/// the dedup by delivery key is durable there: no second instance.
#[test]
fn redelivery_after_target_already_applied_and_failed_over_is_not_duplicated() {
    let (mut sender, mut target, _, mut target_log, dispatch) = dispatched_with_target_log();
    // The target's committed log: deployment install + delivery.
    let applied = target.apply_command(routed(&dispatch)).unwrap();
    target_log.extend(applied.iter().cloned());
    assert_eq!(instances(&target), 1);
    drop(target);

    let mut new_target = Engine::replay_partition(1, target_log);
    new_target.set_num_partitions(2);
    assert_eq!(instances(&new_target), 1);
    // The receipt was lost: the sender still re-drives.
    let redriven = sender.pending_start_dispatches();
    assert_eq!(redriven, vec![dispatch.clone()]);
    let again = new_target.apply_command(routed(&redriven[0])).unwrap();
    assert_eq!(instances(&new_target), 1, "no duplicate: {again:?}");
    let receipt = again
        .iter()
        .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
        .expect("the re-delivery is re-acknowledged");
    sender.apply_command(routed(receipt)).unwrap();
    assert!(sender.pending_start_dispatches().is_empty());
}

/// Rolling upgrade (#2404 review): before the replicated `start-dispatch-ack-v1`
/// latch, sender and target journal exactly the previous release's events for
/// the same commands: no latch record, no retained dispatch, no receipt, no
/// pinned dedup entry. A mixed-version cluster therefore never journals
/// different events for one committed command.
#[test]
fn before_the_latch_the_previous_release_events_are_journaled() {
    let (sender, mut target, log, _, dispatch) = dispatched_under(false);
    assert!(!sender.start_dispatch_ack_required());
    assert!(!log
        .iter()
        .any(|e| matches!(e, Event::StartDispatchAckActivated { .. })));
    assert!(matches!(
        dispatch,
        Event::StartInstanceDispatched {
            ack_protocol: false,
            ..
        }
    ));
    assert!(sender.pending_start_dispatches().is_empty());
    for round in 0..2 {
        let events = target.apply_command(routed(&dispatch)).unwrap();
        assert!(
            !events.iter().any(|e| matches!(
                e,
                Event::StartInstanceDispatchDelivered { .. }
                    | Event::StartDispatchAckActivated { .. }
                    | Event::RoutedDeliveryRecorded {
                        awaiting_ack: true,
                        ..
                    }
            )),
            "round {round}: {events:?}"
        );
    }
    assert_eq!(instances(&target), 1, "the legacy dedup still holds");
    assert!(target.pending_start_dispatch_receipts().is_empty());
    assert!(!target.start_dispatch_ack_required());
}

/// The latch is committed through the log (#2404 review): the first command
/// applied under an enabling envelope records `StartDispatchAckActivated`
/// exactly once, BEFORE the dispatch that uses it; it survives replay and a
/// snapshot; and a later disabling envelope cannot undo it.
#[test]
fn the_latch_is_recorded_once_and_is_one_way() {
    let (mut sender, _, log, _, dispatch) = dispatched_under(true);
    let latches: Vec<usize> = log
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, Event::StartDispatchAckActivated { partition: 0 }))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(latches.len(), 1, "{log:?}");
    let dispatched_at = log.iter().position(|e| *e == dispatch).unwrap();
    assert!(latches[0] < dispatched_at);
    assert!(matches!(
        dispatch,
        Event::StartInstanceDispatched {
            ack_protocol: true,
            ..
        }
    ));
    sender.set_start_dispatch_ack(false);
    let later = sender.apply_command_at(publish("later"), 2_000).unwrap();
    assert!(!later
        .iter()
        .any(|e| matches!(e, Event::StartDispatchAckActivated { .. })));
    assert!(sender.start_dispatch_ack_required(), "one-way");
    let replayed = Engine::replay(log.clone());
    assert!(replayed.start_dispatch_ack_required());
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(sender.snapshot());
        assert!(restored.start_dispatch_ack_required());
    }
}

/// The cluster-wide envelope flips while a pre-latch dispatch is in flight
/// (#2404 review): the dispatch was journaled without the protocol, so it is
/// never retained, and the now-latched target still deduplicates its
/// re-delivery (no second instance) and answers it.
#[test]
fn a_pre_latch_dispatch_delivered_after_the_latch_is_not_duplicated() {
    let (sender, mut target, _, _, dispatch) = dispatched_under(false);
    assert!(sender.pending_start_dispatches().is_empty());
    target.apply_command(routed(&dispatch)).unwrap();
    target.set_start_dispatch_ack(true);
    let events = target.apply_command(routed(&dispatch)).unwrap();
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::StartDispatchAckActivated { partition: 1 })));
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. })));
    assert_eq!(instances(&target), 1);
}

/// Partitions activate `start-dispatch-ack-v1` independently (#2404): a sender
/// past its latch re-drives the dispatch until it sees a receipt, so a target
/// whose own latch is not yet active must NOT record it unpinned (an evictable
/// dedup entry would let the re-drive mint a duplicate). It rejects retryably,
/// records nothing, and once its protocol activates the re-drive is delivered
/// with a pinned entry and a receipt.
#[test]
fn ack_protocol_dispatch_to_an_unlatched_target_is_deferred_not_recorded_unpinned() {
    let (_sender, mut target, _log, _tlog, dispatch) = dispatched_under_each(true, false);
    let Event::StartInstanceDispatched {
        delivery_key,
        ack_protocol,
        ..
    } = dispatch
    else {
        unreachable!()
    };
    assert!(
        ack_protocol,
        "the latched sender requires the receipt protocol"
    );
    // The target's capability gate is closed (e.g. it lost contact with a
    // member), so it has not latched.
    let err = target.apply_command(routed(&dispatch)).unwrap_err();
    assert!(
        matches!(err, EngineError::StartDispatchAckPending { delivery_key: k } if k == delivery_key),
        "{err:?}"
    );
    assert!(!target.state.routed_deliveries.contains(delivery_key));
    assert!(!target.start_dispatch_ack_required());
    // The protocol activates on the target: the re-drive now lands pinned.
    target.set_start_dispatch_ack(true);
    let events = target.apply_command(routed(&dispatch)).unwrap();
    assert!(target.state.routed_deliveries.is_awaiting_ack(delivery_key));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::StartInstanceDispatchDelivered { delivery_key: k, .. } if *k == delivery_key
    )));
}

/// A rejected dispatch mutates nothing (#2404 review r4792555115): an
/// `ack_protocol` dispatch reaching an unlatched target whose envelope enables
/// the protocol, but which has not installed the definition yet, is rejected
/// retryably. The rejection discards the command's events, so it must not
/// leave the latch set live either: otherwise later commands would omit the
/// activation record and replay would restore different protocol state.
#[test]
fn a_rejected_ack_protocol_dispatch_does_not_set_the_latch() {
    let (_sender, _target, _log, _tlog, dispatch) = dispatched_under_each(true, true);
    // A fresh target: envelope enabled, nothing applied, no definition yet.
    let mut target = Engine::with_partition(1);
    target.set_num_partitions(2);
    target.set_start_dispatch_ack(true);
    let err = target.apply_command(routed(&dispatch)).unwrap_err();
    assert!(
        !matches!(err, EngineError::StartDispatchAckPending { .. }),
        "an enabling envelope is not a pending latch: {err:?}"
    );
    assert!(
        !target.start_dispatch_ack_required(),
        "a rejected command left the latch set: {err:?}"
    );
    let replayed = Engine::replay_partition(1, Vec::new());
    assert_eq!(
        replayed.start_dispatch_ack_required(),
        target.start_dispatch_ack_required()
    );
}

/// The sender, the target, and the first `n` keyed dispatches the sender
/// routed to partition 1, in minting order.
fn dispatched_n(n: usize) -> (Engine, Engine, Vec<Event>) {
    let (mut sender, target, _, first) = dispatched();
    let mut out = vec![first];
    let mut i = 100;
    while out.len() < n {
        assert!(i < 200, "not enough dispatches to partition 1");
        let events = sender
            .apply_command_at(publish(&format!("k{i}")), 1_000)
            .unwrap();
        out.extend(events.into_iter().filter(|e| {
            matches!(e, Event::StartInstanceDispatched { target_partition: 1, delivery_key, .. } if *delivery_key != 0)
        }));
        i += 1;
    }
    (sender, target, out)
}

/// Runs the full handshake for `dispatch`: the target applies it, the sender
/// acknowledges the receipt, the target applies the settlement.
fn deliver_and_settle(sender: &mut Engine, target: &mut Engine, dispatch: &Event) {
    let delivered = target.apply_command(routed(dispatch)).unwrap();
    let receipt = delivered
        .iter()
        .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
        .unwrap()
        .clone();
    let ack = sender.apply_command(routed(&receipt)).unwrap();
    target.apply_command(settle(&ack[0])).unwrap();
}

/// #2501 (the TOCTOU of #2404): a copy of the dispatch is still in flight in
/// the host (its "already acknowledged?" check passed before another copy
/// completed the handshake). Delivery → receipt → ack → settlement → the
/// settled dedup entry is evicted → the late copy lands. It must be rejected
/// as a duplicate, not mint a second process instance.
#[test]
fn delayed_duplicate_after_settlement_and_eviction_is_rejected() {
    let (mut sender, mut target, _, dispatch) = dispatched();
    deliver_and_settle(&mut sender, &mut target, &dispatch);
    assert_eq!(instances(&target), 1);
    target.state.routed_deliveries.set_cap(0);
    assert!(!target
        .state
        .routed_deliveries
        .contains(delivery_key_of(&dispatch)));
    let late = target.apply_command(routed(&dispatch)).unwrap();
    assert_eq!(instances(&target), 1, "late duplicate minted: {late:?}");
}

/// #2501: the dedup entry of a settled dispatch must stay pinned while an
/// OLDER dispatch of the same sender is still pending, because the
/// tombstone (the sender's low watermark) cannot cover it yet. Once the older
/// one is acknowledged, the re-driven receipt settles it under the raised
/// watermark, and a late duplicate of either is still rejected.
#[test]
fn settled_dispatch_stays_pinned_until_the_watermark_covers_it() {
    let (mut sender, mut target, d) = dispatched_n(2);
    let (older, newer) = (&d[0], &d[1]);
    // The older dispatch is stuck in flight; the newer completes.
    deliver_and_settle(&mut sender, &mut target, newer);
    target.state.routed_deliveries.set_cap(0);
    assert!(
        target
            .state
            .routed_deliveries
            .contains(delivery_key_of(newer)),
        "evicted while an older dispatch is pending"
    );
    let late = target.apply_command(routed(newer)).unwrap();
    assert_eq!(instances(&target), 1, "late duplicate minted: {late:?}");

    // The older one lands and is acknowledged.
    deliver_and_settle(&mut sender, &mut target, older);
    assert_eq!(instances(&target), 2);
    // The newer one's receipt is still re-driven; its answer now covers it.
    for receipt in target.pending_start_dispatch_receipts() {
        let ack = sender.apply_command(routed(&receipt)).unwrap();
        target.apply_command(settle(&ack[0])).unwrap();
    }
    assert!(target.pending_start_dispatch_receipts().is_empty());
    assert_eq!(target.state.routed_deliveries.len(), 0, "all evicted");
    for d in [older, newer] {
        target.apply_command(routed(d)).unwrap();
    }
    assert_eq!(instances(&target), 2, "no late duplicate minted");
}

/// #2501: ties the Kani protocol model (`start_dispatch_dedup::model`) to the
/// production reducers. Every op sequence up to the bound is driven through
/// both the model and a real sender/target pair (target ledger cap 0, the
/// model's adversarial eviction), comparing every observable after each
/// step: instances minted per dispatch, the target's ledger and pin, the
/// sender's pending set, op enablement, and which keys the target's
/// watermark covers.
#[test]
fn protocol_model_refines_the_engine() {
    use crate::state::start_dispatch_dedup::model::{key, Model, Op, N};

    struct Prod {
        sender: Engine,
        target: Engine,
        d: Vec<Event>,
        receipt: Vec<Option<Event>>,
        ack: Vec<Option<Event>>,
        starts: [u8; N],
    }
    fn fresh() -> Prod {
        let (sender, mut target, d) = dispatched_n(N);
        assert_eq!(sender.pending_start_dispatches(), d, "only the model's");
        target.state.routed_deliveries.set_cap(0);
        Prod {
            sender,
            target,
            d,
            receipt: vec![None; N],
            ack: vec![None; N],
            starts: [0; N],
        }
    }
    fn step(p: &mut Prod, op: Op) {
        match op {
            Op::Deliver(i) => {
                let out = p.target.apply_command(routed(&p.d[i])).unwrap();
                let created = out
                    .iter()
                    .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
                    .count();
                p.starts[i] += u8::try_from(created).unwrap();
                p.receipt[i] = out
                    .into_iter()
                    .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }));
                assert!(p.receipt[i].is_some(), "every delivery is answered");
            }
            Op::Ack(i) => {
                let r = p.receipt[i].clone().unwrap();
                let out = p.sender.apply_command(routed(&r)).unwrap();
                assert_eq!(out.len(), 1);
                p.ack[i] = Some(out[0].clone());
            }
            Op::Settle(i) => {
                let a = p.ack[i].clone().unwrap();
                p.target.apply_command(settle(&a)).unwrap();
            }
        }
    }
    fn check(m: &Model, p: &Prod, trace: &[Op]) {
        let wm = p
            .target
            .state
            .start_dispatch_watermarks
            .get(&0)
            .copied()
            .unwrap_or(0);
        for i in 0..N {
            let dk = delivery_key_of(&p.d[i]);
            let ledger = &p.target.state.routed_deliveries;
            assert_eq!(m.starts[i], p.starts[i], "starts {i} after {trace:?}");
            assert_eq!(m.recorded[i], ledger.contains(dk), "ledger {i} {trace:?}");
            assert_eq!(
                m.recorded[i],
                ledger.is_awaiting_ack(dk),
                "pin {i} {trace:?}"
            );
            assert_eq!(
                m.pending[i],
                p.sender.is_start_dispatch_pending(dk),
                "pending {i} {trace:?}"
            );
            assert_eq!(m.answered[i], p.receipt[i].is_some(), "{trace:?}");
            assert_eq!(m.acked[i] != 0, p.ack[i].is_some(), "{trace:?}");
            assert_eq!(key(i) < m.watermark, dk < wm, "covers {i} {trace:?}");
        }
    }
    fn walk(m: Model, trace: &mut Vec<Op>, depth: usize, runs: &mut usize) {
        // Replay the trace on a fresh engine pair (engines are not `Clone`).
        let mut p = fresh();
        let mut mm = Model::new();
        for &op in trace.iter() {
            assert!(mm.step(op));
            step(&mut p, op);
            check(&mm, &p, trace);
        }
        assert_eq!(mm, m);
        *runs += 1;
        if depth == 0 {
            return;
        }
        for op in Op::ALL {
            let mut next = m;
            if next.step(op) {
                trace.push(op);
                walk(next, trace, depth - 1, runs);
                trace.pop();
            }
        }
    }
    let mut runs = 0;
    walk(Model::new(), &mut Vec::new(), 7, &mut runs);
    assert!(runs > 10_000, "explored {runs} sequences");
}

/// #2501 (review r4809046499): after the settled entry is evicted, the
/// persisted per-sender watermark is the only guard against a second start.
/// It must survive a target restart: partition-journal replay and a JSON
/// snapshot round-trip both restore it, so a late copy is answered with a
/// receipt but mints no second instance.
#[test]
fn late_copy_after_settlement_and_eviction_is_rejected_across_target_restart() {
    let (mut sender, mut target, _, mut tlog, dispatch) = dispatched_with_target_log();
    let delivered = target.apply_command(routed(&dispatch)).unwrap();
    let receipt = delivered
        .iter()
        .find(|e| matches!(e, Event::StartInstanceDispatchDelivered { .. }))
        .unwrap()
        .clone();
    tlog.extend(delivered);
    let ack = sender.apply_command(routed(&receipt)).unwrap();
    tlog.extend(target.apply_command(settle(&ack[0])).unwrap());
    assert_eq!(instances(&target), 1);
    let key = delivery_key_of(&dispatch);

    let check = |mut restored: Engine, how: &str| {
        restored.set_num_partitions(2);
        restored.state.routed_deliveries.set_cap(0);
        assert!(
            !restored.state.routed_deliveries.contains(key),
            "{how}: entry not evicted"
        );
        let late = restored.apply_command(routed(&dispatch)).unwrap();
        assert!(
            late.iter().any(|e| matches!(
                e,
                Event::StartInstanceDispatchDelivered { delivery_key: k, .. } if *k == key
            )),
            "{how}: late copy not answered with a receipt: {late:?}"
        );
        assert_eq!(
            instances(&restored),
            1,
            "{how}: late duplicate minted: {late:?}"
        );
    };
    check(Engine::replay_partition(1, tlog), "replay");
    #[cfg(feature = "serde")]
    {
        let json = serde_json::to_string(&target.snapshot()).unwrap();
        check(
            Engine::from_snapshot(serde_json::from_str(&json).unwrap()),
            "snapshot",
        );
    }
}
