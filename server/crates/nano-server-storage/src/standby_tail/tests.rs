use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nanobpmn_engine_core::{Event, Record};

use super::*;
use crate::seglog::{self, ActiveSegment, SegShared};

fn shared(dir: &std::path::Path, segment_bytes: u64) -> Arc<SegShared> {
    Arc::new(SegShared {
        dir: dir.to_path_buf(),
        active_path: dir.join("journal.jsonl"),
        total_events: AtomicU64::new(0),
        active_start: AtomicU64::new(0),
        sealed: Mutex::new(Vec::new()),
        segment_bytes,
        per_partition_total: Vec::new(),
        per_partition_active_start: Vec::new(),
        compress: false,
        checkpoint_gate: Arc::default(),
    })
}

fn record(i: u64) -> Record {
    Record {
        event: Event::ProcessInstanceCompleted { instance_key: i },
        operation_reference: i.is_multiple_of(2).then_some(i as i64),
    }
}

#[test]
fn split_batches_tiles_or_refuses() {
    assert_eq!(split_batches(10, &[], 0), Some(vec![]));
    assert_eq!(
        split_batches(10, &[12, 13, 16], 6),
        Some(vec![(0, 2), (2, 3), (3, 6)])
    );
    // Short of the records, past them, out of order, empty, below `after`.
    assert_eq!(split_batches(10, &[12], 3), None);
    assert_eq!(split_batches(10, &[14], 3), None);
    assert_eq!(split_batches(10, &[12, 11, 13], 3), None);
    assert_eq!(split_batches(10, &[12, 12, 13], 3), None);
    assert_eq!(split_batches(10, &[9, 13], 3), None);
    assert_eq!(split_batches(10, &[], 3), None);
}

#[test]
fn decide_hold_counts_segments_after_the_ack_and_releases_past_the_budget() {
    let ends = [10, 20, 30];
    let bytes = [100, 100, 100];
    assert_eq!(
        decide_hold(20, &ends, &bytes, 5, 1_000),
        HoldDecision::Hold {
            floor: 20,
            held_bytes: 105
        }
    );
    assert_eq!(
        decide_hold(0, &ends, &bytes, 5, 1_000),
        HoldDecision::Hold {
            floor: 0,
            held_bytes: 305
        }
    );
    assert_eq!(
        decide_hold(0, &ends, &bytes, 5, 300),
        HoldDecision::Release { held_bytes: 305 }
    );
    // Totality: overflowing sizes saturate, missing sizes count as zero.
    assert_eq!(
        decide_hold(0, &ends, &[u64::MAX, 1], u64::MAX, u64::MAX),
        HoldDecision::Hold {
            floor: 0,
            held_bytes: u64::MAX
        }
    );
}

/// The unknown-variant rule: a record this build cannot decode stops the
/// tail with the typed error at its position; nothing after it is returned.
#[test]
fn an_unknown_variant_stops_the_tail_typed() {
    let mut lines = encode_tail(&[record(1), record(2)]).unwrap();
    lines.insert(1, r#"{"event":{"EventFromTheFuture":{"x":1}}}"#.to_string());
    match decode_tail(40, &lines) {
        Err(TailError::UnknownVariant { position, error }) => {
            assert_eq!(position, 42);
            assert!(matches!(error, EventDecodeError::UnknownVariant { .. }));
        }
        other => panic!("expected the typed unknown-variant stop, got {other:?}"),
    }
    let ok = decode_tail(40, &encode_tail(&[record(1), record(2)]).unwrap()).unwrap();
    assert_eq!(ok, vec![record(1), record(2)]);
}

/// Journal first: appended records are durable in the standby's own log,
/// across seals, and the record reader serves them back with their
/// operation references, from any position.
#[test]
fn appended_records_read_back_across_seals() {
    let dir = crate::basecopy::tests::temp_dir("standby-tail-append");
    std::fs::create_dir_all(&dir).unwrap();
    let shared = shared(&dir, 200);
    {
        let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
        for chunk in (1..=12).collect::<Vec<u64>>().chunks(3) {
            let records: Vec<Record> = chunk.iter().map(|i| record(*i)).collect();
            append_records(&mut seg, &records).unwrap();
        }
    }
    assert!(
        !shared.sealed.lock().unwrap().is_empty(),
        "the small segment size seals"
    );
    let mut got = Vec::new();
    let mut from = 0;
    while from < 12 {
        let chunk = seglog::read_records_chunk(&shared, from, 12).unwrap();
        from += chunk.len() as u64;
        got.extend(chunk);
    }
    assert_eq!(got, (1..=12).map(record).collect::<Vec<_>>());
    let (engine, rec) = seglog::recover(&dir).unwrap();
    assert_eq!(
        rec.total_events, 12,
        "a restart resumes at its own position"
    );
    drop(engine);
    // The hold sees every segment after the ack, and none before it.
    let all = decide_hold_now(&shared, 0, 0, u64::MAX);
    let tail = decide_hold_now(&shared, 12, 0, u64::MAX);
    match (all, tail) {
        (HoldDecision::Hold { held_bytes: a, .. }, HoldDecision::Hold { held_bytes: t, .. }) => {
            assert!(a > t, "{a} > {t}")
        }
        other => panic!("{other:?}"),
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A follower killed between the write and the fsync of a batch leaves records
/// in the page cache only. The next one recovers them and may find nothing new
/// at the source, so opening the journal must make them durable.
#[test]
fn a_recovered_unsynced_tail_is_synced_once_on_open() {
    let dir = crate::basecopy::tests::temp_dir("standby-tail-unsynced");
    std::fs::create_dir_all(&dir).unwrap();
    {
        let mut seg = ActiveSegment::open(shared(&dir, u64::MAX)).unwrap();
        let mut buf = encode_tail(&[record(1), record(2)]).unwrap().join("\n");
        buf.push('\n');
        seg.write_all(buf.as_bytes(), 2).unwrap();
        assert_eq!(seg.fsyncs.load(Ordering::SeqCst), 0, "killed before it");
    }
    let (_, recovery) = seglog::recover(&dir).unwrap();
    assert_eq!(recovery.total_events, 2);
    let mut seg = open_durable(Arc::clone(&recovery.shared)).unwrap();
    append_records(&mut seg, &[]).unwrap();
    assert_eq!(seg.fsyncs.load(Ordering::SeqCst), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4454: held document bytes count against the same budget as segments.
#[test]
fn held_documents_share_the_segment_budget() {
    assert!(matches!(
        decide_hold(0, &[], &[], 60, 100),
        HoldDecision::Hold { .. }
    ));
    let shared = shared(std::path::Path::new("unused"), 0);
    assert!(matches!(
        decide_hold_now(&shared, 0, 100, 100),
        HoldDecision::Hold {
            held_bytes: 100,
            ..
        }
    ));
    assert!(matches!(
        decide_hold_now(&shared, 0, 101, 100),
        HoldDecision::Release { held_bytes: 101 }
    ));
}

/// #4454: over every small input, the selected documents are exactly those
/// at or below the selected events' end, unless the limit cuts them, and
/// then no event is selected past an undelivered document; a round always
/// makes progress.
#[test]
fn selected_events_never_pass_an_undelivered_document() {
    let after = 10u64;
    let ends = [12u64, 13, 16];
    for n_ends in 0..=ends.len() {
        let ends = &ends[..n_ends];
        // Every sorted list of up to 4 positions in 10..=17.
        let mut lists = vec![vec![]];
        for _ in 0..4 {
            for l in lists.clone() {
                for p in l.last().copied().unwrap_or(after)..=17 {
                    let mut l = l.clone();
                    l.push(p);
                    lists.push(l);
                }
            }
        }
        for at in lists {
            for max in 1..=3 {
                let (batches, docs) = select_documents(after, ends, &at, max);
                assert!(batches <= n_ends && docs <= max && docs <= at.len());
                let end = if batches == 0 {
                    after
                } else {
                    ends[batches - 1]
                };
                let due = at.iter().filter(|p| **p <= end).count();
                if batches > 0 {
                    assert_eq!(docs, due, "{at:?} {ends:?} {max}");
                } else {
                    assert!(docs >= due.min(max));
                }
                if n_ends > 0 {
                    assert!(batches > 0 || docs > 0, "progress");
                }
            }
        }
    }
}

/// #4537: after a checkpoint the next start reads the snapshot and only the
/// records after it, and recovers the same state.
#[test]
fn a_checkpoint_leaves_only_the_later_records_to_replay() {
    use nanobpmn_engine_core::digest::handover_digest;
    use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

    let dir = std::env::temp_dir().join(format!("nano-tail-checkpoint-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let demo = ProcessBuilder::new("demo")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut source = Engine::new();
    let mut records = |command| -> Vec<Record> {
        let events = source.apply_command(command).unwrap();
        events
            .into_iter()
            .map(|event| Record {
                event,
                operation_reference: None,
            })
            .collect()
    };
    let mut before = records(Command::DeployProcess(demo));
    before.extend(records(Command::create_instance("demo")));
    let after = records(Command::create_instance("demo"));

    let (mut engine, recovery) = seglog::recover(&dir).unwrap();
    let mut seg = open_durable(Arc::clone(&recovery.shared)).unwrap();
    let follow = |engine: &mut Engine, seg: &mut ActiveSegment, records: &[Record]| {
        append_records(seg, records).unwrap();
        engine.apply_replayed_events(records.iter().map(|r| r.event.clone()));
    };
    follow(&mut engine, &mut seg, &before);
    let position = before.len() as u64;
    // Events the read model has not projected stay in the hot journal.
    checkpoint(&mut seg, &engine, 0).unwrap();
    assert_eq!(seglog::recover(&dir).unwrap().1.first_index, 0);
    checkpoint(&mut seg, &engine, position).unwrap();
    // Nothing new: nothing to do.
    checkpoint(&mut seg, &engine, position).unwrap();
    follow(&mut engine, &mut seg, &after);

    let (recovered, recovery) = seglog::recover(&dir).unwrap();
    assert_eq!(recovery.first_index, position);
    assert_eq!(recovery.events.len(), after.len());
    assert_eq!(recovery.total_events, position + after.len() as u64);
    assert_eq!(
        handover_digest(recovered.state()).unwrap(),
        handover_digest(engine.state()).unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4537: a crash between a seal's rename and its head file leaves the head
/// behind. The next checkpoint must bring it up to date before it compacts the
/// sealed segments, the only other record of where the journal starts.
#[test]
fn a_checkpoint_repairs_a_head_left_behind_by_a_crash() {
    use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

    let dir = std::env::temp_dir().join(format!("nano-tail-stale-head-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let demo = ProcessBuilder::new("demo")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    let records: Vec<Record> = Engine::new()
        .apply_command(Command::DeployProcess(demo))
        .unwrap()
        .into_iter()
        .map(|event| Record {
            event,
            operation_reference: None,
        })
        .collect();
    let position = records.len() as u64;
    {
        let recovery = seglog::recover(&dir).unwrap().1;
        let mut seg = open_durable(Arc::clone(&recovery.shared)).unwrap();
        append_records(&mut seg, &records).unwrap();
        seg.seal().unwrap();
    }
    std::fs::remove_file(dir.join(seglog::HEAD_NAME)).unwrap();

    let (engine, recovery) = seglog::recover(&dir).unwrap();
    assert_eq!(recovery.total_events, position);
    let mut seg = open_durable(Arc::clone(&recovery.shared)).unwrap();
    checkpoint(&mut seg, &engine, position).unwrap();

    let recovery = seglog::recover(&dir).unwrap().1;
    assert_eq!(recovery.first_index, position, "compacted");
    assert_eq!(recovery.total_events, position);
    let _ = std::fs::remove_dir_all(&dir);
}
