//! #3927: the canonical subscription's process id (#3595) is emitted unless
//! the leader's replicated envelope withholds it (some member lacks
//! `subscription-process-id-v1`), and the retained state's dependency on it
//! is a sticky latch.
use super::*;

const N: u64 = 2;

/// A correlation value that hashes off the instance partition (0).
fn remote_key() -> String {
    ('a'..='z')
        .map(|c| c.to_string())
        .find(|k| state::subscription_partition(k, N) == 1)
        .expect("some key hashes to partition 1")
}

fn opening_process_ids(envelope: Option<bool>) -> (Engine, Vec<Option<String>>) {
    let mut engine = Engine::with_partition(0);
    engine.set_num_partitions(N);
    if let Some(enabled) = envelope {
        engine.set_subscription_process_id(enabled);
    }
    engine
        .apply_command(Command::DeployProcess(process_with_message_catch()))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with(
            "await-payment",
            vars(&[("orderId", Value::Str(remote_key()))]),
        ))
        .unwrap();
    let ids = events
        .iter()
        .filter_map(|e| match e {
            Event::MessageSubscriptionOpening { process_id, .. } => Some(process_id.clone()),
            _ => None,
        })
        .collect();
    (engine, ids)
}

/// Item 1: until the replicated envelope enables the capability, the
/// instance partition journals the opening WITHOUT the process id — the
/// bytes a pre-#3595 replica of the same group journals — so a mixed-version
/// group's digest chains cannot diverge.
#[test]
fn an_opening_omits_the_process_id_until_the_envelope_enables_it() {
    let (legacy, ids) = opening_process_ids(None);
    assert_eq!(ids, vec![None]);
    assert!(!legacy.subscription_process_id_required());

    let (enabled, ids) = opening_process_ids(Some(true));
    assert_eq!(ids, vec![Some("await-payment".to_string())]);
    assert!(enabled.subscription_process_id_required());
}

/// Positive envelope bit (#3927 review): a replica applying an entry whose
/// `subscription_process_id` bit is ABSENT (a pre-#3595 or v0.27.0 leader,
/// or a current leader while some member lacks the envelope capability)
/// journals the id-less opening, so it diverges from a v0.27.0 replica that
/// always carries the id — the mixed-v0.27.0 limitation the upgrade note
/// documents. With the bit set, every current replica journals the id.
#[test]
fn the_positive_envelope_bit_decides_the_opening_bytes() {
    // The v0.27.0 replica: its engine always carries the id.
    let (_, v0_27_0) = opening_process_ids(Some(true));
    assert_eq!(v0_27_0, vec![Some("await-payment".to_string())]);
    // Bit absent: decodes as `false`, the opening omits the id.
    let absent = false;
    let (_, current) = opening_process_ids(Some(absent));
    assert_eq!(current, vec![None]);
    assert_ne!(current, v0_27_0, "absent bit must not emit the id");
    let (_, pre_3595) = opening_process_ids(None);
    assert_eq!(current, pre_3595);
    // Bit set: the id is journaled, matching an id-bearing replica.
    let (_, enabled) = opening_process_ids(Some(true));
    assert_eq!(enabled, v0_27_0);
}

/// Once an id-bearing opening was applied, the latch keeps later openings
/// id-bearing even if a later envelope bit reads `false` (one-way).
#[test]
fn the_latch_keeps_openings_id_bearing_after_the_envelope_drops() {
    let (mut engine, _) = opening_process_ids(Some(true));
    engine.set_subscription_process_id(false);
    let events = engine
        .apply_command(Command::create_instance_with(
            "await-payment",
            vars(&[("orderId", Value::Str(remote_key()))]),
        ))
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::MessageSubscriptionOpening { process_id: Some(id), .. } if id == "await-payment"
    )));
}

/// Item 3: on the message partition the requirement survives the
/// subscription's close, a snapshot install and a full replay, and a
/// snapshot written before the latch existed still requires it from the
/// subscription it holds.
#[cfg(feature = "serde")]
#[test]
fn the_message_partition_requirement_is_a_sticky_latch() {
    let mut engine = Engine::with_partition(1);
    engine.set_num_partitions(N);
    assert!(!engine.subscription_process_id_required());
    let open = |process_id: Option<&str>| Command::OpenMessageSubscription {
        subscription_key: crate::compose_key(0, 10),
        instance_key: crate::compose_key(0, 11),
        element_instance_key: crate::compose_key(0, 12),
        element_id: "catch".into(),
        message_name: "payment".into(),
        correlation_key: remote_key(),
        kind: state::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: 0,
        start_message_key: None,
        process_id: process_id.map(str::to_string),
    };
    assert!(!open(None).carries_subscription_process_id());
    assert!(open(Some("p")).carries_subscription_process_id());

    let mut journal = engine.apply_command(open(Some("p"))).unwrap();
    assert!(engine.subscription_process_id_required());
    let held = engine.snapshot();

    journal.extend(
        engine
            .apply_command(Command::CloseMessageSubscription {
                subscription_key: crate::compose_key(0, 10),
                instance_key: crate::compose_key(0, 11),
                element_instance_key: crate::compose_key(0, 12),
                element_id: "catch".into(),
                delivery_key: 0,
            })
            .unwrap(),
    );
    assert!(
        engine.subscription_process_id_required(),
        "kept after close"
    );
    // A snapshot (entries purged) whose subscription records are gone still
    // carries the latch.
    let mut purged = engine.snapshot();
    purged.state.message_subscriptions = Default::default();
    assert!(Engine::from_snapshot(purged).subscription_process_id_required());
    assert!(Engine::replay_partition(1, journal).subscription_process_id_required());

    // A snapshot written by a #3595 binary, before the latch existed.
    let mut legacy = held;
    legacy.state.subscription_process_id_latched = false;
    let mut restored = Engine::from_snapshot(legacy);
    assert!(restored.subscription_process_id_required());
    // Restore -> the last id-bearing subscription goes -> snapshot ->
    // restore: restoration normalized the latch, so it survives the loss of
    // its only evidence (#3927 review).
    restored
        .apply_command(Command::CloseMessageSubscription {
            subscription_key: crate::compose_key(0, 10),
            instance_key: crate::compose_key(0, 11),
            element_instance_key: crate::compose_key(0, 12),
            element_id: "catch".into(),
            delivery_key: 0,
        })
        .unwrap();
    let mut evicted = restored.snapshot();
    evicted.state.message_subscriptions = Default::default();
    assert!(evicted.state.subscription_process_id_latched);
    assert!(Engine::from_snapshot(evicted).subscription_process_id_required());

    // An id-less open never latches.
    let mut plain = Engine::with_partition(1);
    plain.set_num_partitions(N);
    plain.apply_command(open(None)).unwrap();
    assert!(!plain.subscription_process_id_required());
}
