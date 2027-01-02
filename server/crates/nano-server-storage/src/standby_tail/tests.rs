use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
        write_gate: Default::default(),
        chunk_cursor: Mutex::default(),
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

/// #5070: a seal renames the active segment well before it registers it. Its
/// bytes count all the way, or a standby far past the budget looks caught up.
#[test]
fn a_segment_being_sealed_counts_against_the_hold() {
    let dir = crate::basecopy::tests::temp_dir("standby-tail-sealing");
    std::fs::create_dir_all(&dir).unwrap();
    let shared = shared(&dir, u64::MAX);
    let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
    append_records(&mut seg, &(1..=12).map(record).collect::<Vec<_>>()).unwrap();
    let written = std::fs::metadata(&shared.active_path).unwrap().len();
    let held = || match decide_hold_now(&shared, 0, 0, u64::MAX) {
        HoldDecision::Hold { held_bytes, .. } => held_bytes,
        other => panic!("{other:?}"),
    };
    assert_eq!(held(), written, "before the seal");
    let release = seglog::boundary_stall::arm(&dir.join(seglog::HEAD_NAME));
    let sealing = std::thread::spawn(move || seg.seal().map(|s| s.end));
    let started = std::time::Instant::now();
    while seglog::list_sealed(&dir).unwrap().is_empty() {
        assert!(started.elapsed() < Duration::from_secs(30), "never sealed");
        assert_eq!(held(), written, "up to the rename");
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(shared.sealed.lock().unwrap().is_empty(), "not registered");
    let during = held();
    drop(release);
    assert_eq!(sealing.join().unwrap().unwrap(), 12);
    assert_eq!(during, written, "while it is being sealed");
    assert_eq!(held(), written, "after the seal");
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
    use nanobpmn_engine_core::digest::handover_digests;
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
    // #4520: no snapshot while the terminal archive is behind, also when that
    // is found only once it is staged, and no compaction if it is found later.
    for fails_at in [1, 2, 3] {
        let mut checks = 0;
        let refused = checkpoint(&mut seg, &engine, position, || {
            checks += 1;
            if checks == fails_at {
                return Err(io::Error::other("behind"));
            }
            Ok(())
        });
        assert!(refused.is_err());
        let snapshot = crate::basecopy::latest_snapshot_covered(&dir).unwrap();
        assert_eq!(snapshot == position, fails_at == 3);
        assert_eq!(seglog::recover(&dir).unwrap().1.first_index, 0, "kept");
    }
    // Events the read model has not projected stay in the hot journal.
    checkpoint(&mut seg, &engine, 0, || Ok(())).unwrap();
    assert_eq!(seglog::recover(&dir).unwrap().1.first_index, 0);
    checkpoint(&mut seg, &engine, position, || Ok(())).unwrap();
    // Nothing new: nothing to do.
    checkpoint(&mut seg, &engine, position, || Ok(())).unwrap();
    follow(&mut engine, &mut seg, &after);

    let (recovered, recovery) = seglog::recover(&dir).unwrap();
    assert_eq!(recovery.first_index, position);
    assert_eq!(recovery.events.len(), after.len());
    assert_eq!(recovery.total_events, position + after.len() as u64);
    assert_eq!(
        handover_digests(&recovered, 0).unwrap(),
        handover_digests(&engine, 0).unwrap()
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
    checkpoint(&mut seg, &engine, position, || Ok(())).unwrap();

    let recovery = seglog::recover(&dir).unwrap().1;
    assert_eq!(recovery.first_index, position, "compacted");
    assert_eq!(recovery.total_events, position);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A journal directory with the records of one deployment appended to its
/// active segment.
fn deployed(
    tag: &str,
) -> (
    std::path::PathBuf,
    nanobpmn_engine_core::Engine,
    ActiveSegment,
) {
    use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};

    let dir = std::env::temp_dir().join(format!("nano-tail-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let demo = ProcessBuilder::new("demo")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    let records: Vec<Record> = engine
        .apply_command(Command::DeployProcess(demo))
        .unwrap()
        .into_iter()
        .map(|event| Record {
            event,
            operation_reference: None,
        })
        .collect();
    let recovery = seglog::recover(&dir).unwrap().1;
    let mut seg = open_durable(Arc::clone(&recovery.shared)).unwrap();
    append_records(&mut seg, &records).unwrap();
    (dir, engine, seg)
}

/// #4537: a covered segment that could not be archived stays in the journal,
/// so the checkpoint fails: a go-live would replay it inside the write pause.
#[test]
fn a_checkpoint_fails_when_a_covered_segment_cannot_be_archived() {
    let (dir, engine, mut seg) = deployed("archive-fails");
    let position = seg.shared().total_events.load(Ordering::Acquire);
    // The archive file cannot be created where a directory is.
    let blocker = dir.join(format!("journal.cold.{:020}.{position:020}.jsonl.z.tmp", 0));
    std::fs::create_dir(&blocker).unwrap();

    let err = checkpoint(&mut seg, &engine, position, || Ok(())).unwrap_err();
    assert!(err.to_string().contains("not compacted"), "{err}");
    assert_eq!(seglog::recover(&dir).unwrap().1.first_index, 0);

    // With the cause gone, the next checkpoint completes.
    std::fs::remove_dir(&blocker).unwrap();
    checkpoint(&mut seg, &engine, position, || Ok(())).unwrap();
    assert_eq!(seglog::recover(&dir).unwrap().1.first_index, position);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4537: without a durable head file the checkpoint fails and compacts
/// nothing, also when it is tried again.
#[test]
fn a_checkpoint_does_not_compact_without_a_durable_head() {
    let (dir, engine, mut seg) = deployed("head-fails");
    let position = seg.shared().total_events.load(Ordering::Acquire);
    // A directory in the way of the head file fails its rename.
    let blocker = dir.join(seglog::HEAD_NAME);
    std::fs::create_dir(&blocker).unwrap();

    for _ in 0..2 {
        let err = checkpoint(&mut seg, &engine, position, || Ok(())).unwrap_err();
        assert!(err.to_string().contains("not compacted"), "{err}");
        assert_eq!(seglog::list_sealed(&dir).unwrap().len(), 1);
    }

    std::fs::remove_dir(&blocker).unwrap();
    checkpoint(&mut seg, &engine, position, || Ok(())).unwrap();
    let recovery = seglog::recover(&dir).unwrap().1;
    assert_eq!(recovery.first_index, position, "compacted");
    assert_eq!(recovery.total_events, position);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4481: a tail poll of the active segment decodes the records it returns
/// (plus at most the frame they sit in), not the whole segment.
#[test]
fn tail_reads_decode_only_the_new_records() {
    let dir = crate::basecopy::tests::temp_dir("standby-tail-bounded");
    std::fs::create_dir_all(&dir).unwrap();
    let shared = shared(&dir, u64::MAX);
    let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
    let backlog: Vec<Record> = (1..=500).map(record).collect();
    append_records(&mut seg, &backlog).unwrap();
    let mut from = 0;
    while from < 500 {
        from += seglog::read_records_chunk(&shared, from, 500)
            .unwrap()
            .len() as u64;
    }
    seglog::chunk_decode_count::take();
    for i in 501..=520u64 {
        append_records(&mut seg, &[record(i)]).unwrap();
        let chunk = seglog::read_records_chunk(&shared, i - 1, i).unwrap();
        assert_eq!(chunk, vec![record(i)]);
        let read = seglog::chunk_decode_count::take();
        assert_eq!(read, (1, 1), "poll for record {i}");
    }
    // A re-read below the cursor still works (from the segment start).
    let again = seglog::read_records_chunk(&shared, 3, 5).unwrap();
    assert_eq!(again, vec![record(4), record(5)]);
}

/// #4481: draining a backlog in small chunks reads, inflates and parses each
/// physical record a bounded number of times, whatever the backlog length and
/// wherever the chunk boundaries fall in the frames.
#[test]
fn draining_a_backlog_in_small_chunks_reads_each_record_once() {
    // Padded so the compressing variant really deflates.
    let padded = |i: u64, pad: usize| {
        let line = encode_tail(&[record(i)]).unwrap().remove(0);
        format!("{line}{}\n", " ".repeat(pad))
    };
    // (events per frame or 0 for plaintext lines, padding, compress)
    for (per_frame, pad, compress) in [(0, 0, false), (2, 0, false), (4, 8192, true)] {
        let dir = crate::basecopy::tests::temp_dir("standby-tail-drain");
        std::fs::create_dir_all(&dir).unwrap();
        let shared = shared(&dir, u64::MAX);
        let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
        let total = 200u64;
        let mut next = 1;
        while next <= total {
            let n = per_frame.max(1);
            let lines: String = (next..next + n).map(|i| padded(i, pad)).collect();
            let bytes = if per_frame == 0 {
                lines.into_bytes()
            } else {
                let frame = seglog::frame_atomic(lines.as_bytes(), n, compress).unwrap();
                assert_eq!(frame.len() < lines.len(), compress);
                frame
            };
            seg.write_all(&bytes, n).unwrap();
            next += n;
        }
        for step in [1, 3] {
            // A re-read from the start also proves the cursor rewinds.
            let mut from = 0;
            while from < total {
                let to = (from + step).min(total);
                seglog::chunk_decode_count::take();
                let chunk = seglog::read_records_chunk(&shared, from, to).unwrap();
                let want: Vec<Record> = (from + 1..=to).map(record).collect();
                assert_eq!(chunk, want, "[{from}, {to})");
                let (lines, physical) = seglog::chunk_decode_count::take();
                let frame = per_frame.max(1);
                let touched = to.div_ceil(frame) - from / frame;
                assert!(
                    physical <= touched && lines <= touched * frame,
                    "[{from}, {to}) of {frame}-event records: \
                     {physical} physical records and {lines} lines read"
                );
                from = to;
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// #4481: a chunk stops reading at its boundary, so what it does not reach is
/// judged by the read that does: the torn-tail and fail-closed rules hold for
/// a record whether or not another follows it.
#[test]
fn a_bounded_chunk_keeps_the_torn_tail_rules() {
    let dir = crate::basecopy::tests::temp_dir("standby-tail-bounded-torn");
    std::fs::create_dir_all(&dir).unwrap();
    let good = |i: u64| format!("{}\n", encode_tail(&[record(i)]).unwrap()[0]);
    let read = |body: String, from: u64, to: u64| {
        let shared = shared(&dir, u64::MAX);
        std::fs::write(&shared.active_path, body).unwrap();
        seglog::read_records_chunk(&shared, from, to)
    };
    let garbled = "{garbled\n";
    // Damage past the boundary does not concern the chunk.
    let body = format!("{}{garbled}{}", good(1), good(2));
    assert_eq!(read(body.clone(), 0, 1).unwrap(), vec![record(1)]);
    // Reached mid-file it is corruption, even behind blank records.
    assert_eq!(
        read(body, 0, 2).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    let behind_blank = format!("{}{garbled}\n\n{}", good(1), good(2));
    assert_eq!(
        read(behind_blank, 0, 2).unwrap_err().kind(),
        std::io::ErrorKind::InvalidData
    );
    // At the tail (blank or unterminated bytes after it included) it is torn.
    for after in ["", "\n\n", "{\"unterminated"] {
        let body = format!("{}{garbled}{after}", good(1));
        assert_eq!(read(body, 0, 2).unwrap(), vec![record(1)], "{after:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A log of `records` 1..=n in its active segment, never sealed by size.
fn log_of(name: &str, n: u64) -> (std::path::PathBuf, Arc<SegShared>, ActiveSegment) {
    let dir = crate::basecopy::tests::temp_dir(name);
    std::fs::create_dir_all(&dir).unwrap();
    let shared = shared(&dir, u64::MAX);
    let mut seg = ActiveSegment::open(Arc::clone(&shared)).unwrap();
    append_records(&mut seg, &(1..=n).map(record).collect::<Vec<_>>()).unwrap();
    (dir, shared, seg)
}

/// #4489: a seal stalled at any of its writes, for however long, never makes
/// the prefix look compacted: a tail read past its wait says "ask again", and
/// one that is still waiting when the seal ends gets the records. The stall is
/// at the head file's write ([`seglog::boundary_stall`]).
#[test]
fn a_stalled_seal_never_reads_as_a_lost_prefix() {
    let (dir, shared, mut seg) = log_of("standby-tail-stalled-seal", 4);
    let head = dir.join(seglog::HEAD_NAME);
    let release = seglog::boundary_stall::arm(&head);
    let sealing = std::thread::spawn(move || seg.seal().map(|info| info.end));
    // The active file is renamed and reopened empty before the head write.
    while std::fs::metadata(&shared.active_path).map_or(true, |m| m.len() > 0) {
        std::thread::sleep(Duration::from_millis(1));
    }
    let stalled = read_tail_records(&shared, 1, 4, Duration::from_millis(200));
    let reader = {
        let shared = Arc::clone(&shared);
        std::thread::spawn(move || read_tail_records(&shared, 1, 4, Duration::from_secs(60)))
    };
    let head_while_stalled = head.exists();
    // Lets the seal finish, before any assertion can leave it blocked.
    drop(release);
    assert_eq!(sealing.join().unwrap().unwrap(), 4);
    assert!(
        !head_while_stalled,
        "the seal was stalled at the head write"
    );
    assert_eq!(std::fs::read_to_string(&head).unwrap(), "4");
    assert_eq!(stalled.unwrap_err().kind(), io::ErrorKind::Interrupted);
    let want: Vec<Record> = (2..=4).map(record).collect();
    assert_eq!(reader.join().unwrap().unwrap(), want);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A seal that fails in its head files has still renamed the segment: its
/// records stay readable, and the next ones land after them (#4489, #4537).
#[test]
fn a_failed_seal_keeps_its_records_readable() {
    let (dir, shared, mut seg) = log_of("standby-tail-failed-seal", 4);
    seg.sync_dir = |_| Err(io::Error::other("no sync"));
    assert!(seg.seal().is_err());
    append_records(&mut seg, &[record(5)]).unwrap();
    let read = read_tail_records(&shared, 0, 5, Duration::ZERO).unwrap();
    assert_eq!(read, (1..=5).map(record).collect::<Vec<_>>());
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4489: between a seal's rename and the fresh active file there is no file
/// at the active path. That is a seal in progress, not a lost prefix.
#[test]
fn a_missing_active_file_is_a_seal_in_progress() {
    let (dir, shared, _seg) = log_of("standby-tail-renamed-active", 4);
    std::fs::rename(&shared.active_path, dir.join("renamed")).unwrap();
    let read = read_tail_records(&shared, 0, 4, Duration::ZERO);
    assert_eq!(read.unwrap_err().kind(), io::ErrorKind::Interrupted);
    std::fs::rename(dir.join("renamed"), &shared.active_path).unwrap();
    let read = read_tail_records(&shared, 0, 4, Duration::ZERO).unwrap();
    assert_eq!(read, (1..=4).map(record).collect::<Vec<_>>());
    let _ = std::fs::remove_dir_all(&dir);
}

/// A compacted prefix is lost at once, without waiting: with later segments
/// left, and with none (e.g. after a source restart).
#[test]
fn a_compacted_prefix_is_lost_without_waiting() {
    let (dir, shared, mut seg) = log_of("standby-tail-compacted", 4);
    seg.seal().unwrap();
    append_records(&mut seg, &[record(5)]).unwrap();
    seg.seal().unwrap();
    append_records(&mut seg, &[record(6)]).unwrap();
    for covered in [4, 5] {
        assert_eq!(seglog::compact(&shared, covered), 1);
        // An hour's wait: only a read that does not wait returns.
        let read = read_tail_records(&shared, 1, 6, Duration::from_secs(3600));
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::NotFound);
    }
    let read = read_tail_records(&shared, 5, 6, Duration::ZERO).unwrap();
    assert_eq!(read, vec![record(6)]);
    // Compaction deleted the file and has not dropped the entry yet.
    seg.seal().unwrap();
    let path = shared.sealed.lock().unwrap()[0].path.clone();
    std::fs::remove_file(path).unwrap();
    let read = read_tail_records(&shared, 5, 6, Duration::from_secs(3600));
    assert_eq!(read.unwrap_err().kind(), io::ErrorKind::NotFound);
    let _ = std::fs::remove_dir_all(&dir);
}
