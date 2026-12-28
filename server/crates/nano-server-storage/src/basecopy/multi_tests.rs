//! Base copy of a journal with several partitions (#4343): one base position
//! per partition, every read-model shard, and recovery with `recover_multi`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nanobpmn_engine_core::{Command, Event};

use super::tests::{demo, dump_tables, temp_dir};
use super::*;
use crate::journal::{ExportBatch, Journal, SharedWriter};
use crate::seglog::{compact_multi, write_multi_snapshot};

const PARTITIONS: usize = 2;

/// A loaded node with two partitions: a compacted prefix, the combined
/// snapshot, a sealed segment past it and an active tail.
struct MultiNode {
    dir: PathBuf,
    journals: Vec<Journal>,
    shared: Arc<SegShared>,
    shards: Vec<(u64, Arc<ReadStore>)>,
    /// Per partition: every event, and how many its shard has projected.
    events: Vec<Vec<Event>>,
    exported: Vec<usize>,
    _exports: std::sync::mpsc::Receiver<ExportBatch>,
}

impl MultiNode {
    fn loaded(tag: &str) -> Self {
        let dir = temp_dir(tag);
        let (writer, recovery) =
            SharedWriter::open_segmented(&dir, &[0, 1], PARTITIONS as u64, None).unwrap();
        let shared = Arc::clone(&recovery.shared);
        let (tx, exports) = std::sync::mpsc::channel();
        let journals = recovery
            .engines
            .into_iter()
            .map(|(p, engine)| {
                let mut j = Journal::from_engine_shared(p, engine, true, &writer);
                j.set_exporter(tx.clone(), Arc::new(AtomicU64::new(0)));
                j
            })
            .collect();
        let shards = (0..PARTITIONS as u64)
            .map(|p| {
                let path = dir.join(shard_file(p));
                (p, Arc::new(ReadStore::open(Some(&path)).unwrap()))
            })
            .collect();
        let mut node = Self {
            dir,
            journals,
            shared,
            shards,
            events: vec![Vec::new(); PARTITIONS],
            exported: vec![0; PARTITIONS],
            _exports: exports,
        };
        let deployed = node.apply(0, Command::DeployProcess(demo()));
        node.journals[1].install_deployment(&deployed).unwrap();
        node.instances(0, 6);
        node.instances(1, 3);
        node.checkpoint();
        node.instances(1, 4);
        let _ = node.journals[0].snapshot_and_rotate().unwrap();
        node.instances(0, 2);
        node.instances(1, 5);
        node.export_all();
        node
    }

    fn apply(&mut self, p: usize, command: Command) -> Vec<Event> {
        let events = self.journals[p].apply_synced(command).unwrap().to_vec();
        self.events[p].extend(events.iter().cloned());
        events
    }

    fn instances(&mut self, p: usize, n: usize) {
        for _ in 0..n {
            self.apply(p, Command::create_instance("demo"));
        }
    }

    fn export_all(&mut self) {
        for (p, store) in &self.shards {
            let p = *p as usize;
            let batch: Vec<&Event> = self.events[p][self.exported[p]..].iter().collect();
            store.export(&batch).unwrap();
            self.exported[p] = self.events[p].len();
        }
    }

    /// Publishes the combined snapshot and compacts what it covers.
    fn checkpoint(&mut self) {
        let mut entries = Vec::new();
        for (p, journal) in self.journals.iter_mut().enumerate() {
            let (snapshot, covered) = journal.snapshot_and_rotate().unwrap();
            entries.push((p as u64, covered, snapshot));
        }
        let covered: Vec<u64> = entries.iter().map(|(_, c, _)| *c).collect();
        write_multi_snapshot(&self.dir, entries).unwrap();
        self.export_all();
        assert_eq!(compact_multi(&self.shared, &covered, &covered), 1);
    }

    fn copy(&self, dest: &Path) -> io::Result<Manifest> {
        create_multi_base_copy(
            &self.shared,
            self.shared.try_checkpoint_permit().unwrap(),
            &self.shards,
            dest,
            &BaseCopySources::default(),
            &|_| {},
        )
    }

    fn lengths(&self) -> Vec<u64> {
        self.events.iter().map(|e| e.len() as u64).collect()
    }
}

fn bases(manifest: &Manifest) -> Vec<u64> {
    manifest
        .partitions
        .iter()
        .map(|p| p.base_position)
        .collect()
}

fn no_varstore(_: &Path) -> io::Result<Option<crate::varstore::VarStore>> {
    Ok(None)
}

#[test]
fn a_copy_of_several_partitions_recovers_each_at_its_base_position() {
    let node = MultiNode::loaded("multi-copy");
    let dest = temp_dir("multi-copy-dest");
    let manifest = node.copy(&dest).unwrap();
    assert_eq!(manifest.version, MULTI_MANIFEST_VERSION);
    assert_eq!(bases(&manifest), node.lengths());
    assert_eq!(manifest.base_position, node.lengths().iter().sum::<u64>());
    for p in &manifest.partitions {
        assert!(p.first_retained_event > 0, "a compacted prefix: {p:?}");
        assert!(p.first_retained_event <= p.snapshot_covered, "{p:?}");
        assert!(p.snapshot_covered < p.base_position, "a tail: {p:?}");
    }
    for (p, _) in &node.shards {
        let name = shard_file(*p);
        assert_eq!(
            dump_tables(&dest.join(&name)),
            dump_tables(&node.dir.join(&name)),
            "{name}"
        );
    }
    let (recovery, _) = recover_multi_base_copy(&dest, None, no_varstore).unwrap();
    assert_eq!(recovery.engines.len(), PARTITIONS);
    for (p, engine) in &recovery.engines {
        assert_eq!(
            serde_json::to_value(engine.snapshot()).unwrap(),
            serde_json::to_value(node.journals[*p as usize].engine().snapshot()).unwrap(),
            "engine of partition {p}"
        );
    }
}

/// With no sealed segment left, the counts come from `journal.pphead`.
#[test]
fn a_copy_right_after_a_compaction_keeps_the_partition_counts() {
    let mut node = MultiNode::loaded("multi-compacted");
    // The older segments go with this checkpoint too.
    let mut entries = Vec::new();
    for (p, journal) in node.journals.iter_mut().enumerate() {
        let (snapshot, covered) = journal.snapshot_and_rotate().unwrap();
        entries.push((p as u64, covered, snapshot));
    }
    write_multi_snapshot(&node.dir, entries).unwrap();
    let covered = node.lengths();
    assert!(compact_multi(&node.shared, &covered, &covered) > 0);
    let dest = temp_dir("multi-compacted-dest");
    let manifest = node.copy(&dest).unwrap();
    for (p, len) in manifest.partitions.iter().zip(node.lengths()) {
        assert_eq!(p.first_retained_event, len);
        assert_eq!(p.snapshot_covered, len);
    }
    recover_multi_base_copy(&dest, None, no_varstore).unwrap();
}

/// The shards never agree on their own while the node writes: the copy pauses
/// the writer, and waits for a shard that is behind.
#[test]
fn a_copy_under_load_waits_for_every_shard() {
    let mut node = MultiNode::loaded("multi-load");
    let (shared, shards) = (Arc::clone(&node.shared), node.shards.clone());
    let dest = temp_dir("multi-load-dest");
    node.instances(1, 3);
    let done = Arc::new(AtomicBool::new(false));
    let manifest = std::thread::scope(|scope| {
        let copy = scope.spawn(|| {
            let permit = shared.try_checkpoint_permit().unwrap();
            let result = create_multi_base_copy(
                &shared,
                permit,
                &shards,
                &dest,
                &BaseCopySources::default(),
                &|_| {},
            );
            done.store(true, Ordering::Release);
            result
        });
        // The journal thread and the exporter are one here, so a paused write
        // delays the projection: the copy must let go and try again.
        while !done.load(Ordering::Acquire) {
            node.instances(0, 1);
            node.instances(1, 1);
            node.export_all();
            std::thread::sleep(Duration::from_millis(5));
        }
        copy.join().unwrap()
    })
    .unwrap();
    let (recovery, _) = recover_multi_base_copy(&dest, None, no_varstore).unwrap();
    for (p, base) in bases(&manifest).into_iter().enumerate() {
        let tail: Vec<&Event> = recovery
            .tagged
            .iter()
            .filter(|(q, _)| *q == p as u64)
            .map(|(_, e)| e)
            .collect();
        let from = recovery.pp_base[p] as usize;
        let want: Vec<&Event> = node.events[p][from..base as usize].iter().collect();
        assert_eq!(tail, want, "the journal of partition {p} up to its base");
    }
}

/// A store that stays busy past the drain limit does not keep the journal
/// writer paused: the copy lets go and tries again.
#[test]
fn a_busy_shard_does_not_hold_the_writer() {
    let mut node = MultiNode::loaded("multi-busy");
    let (shared, shards) = (Arc::clone(&node.shared), node.shards.clone());
    let dest = temp_dir("multi-busy-dest");
    std::thread::scope(|scope| {
        let busy = shards[1].1.copy_barrier();
        let copy = scope.spawn(|| {
            create_multi_base_copy(
                &shared,
                shared.try_checkpoint_permit().unwrap(),
                &shards,
                &dest,
                &BaseCopySources::default(),
                &|_| {},
            )
        });
        while !shared.write_gate.is_paused() {
            std::thread::yield_now();
        }
        let (wrote, written) = std::sync::mpsc::channel();
        let writer = scope.spawn(move || {
            node.instances(0, 1);
            wrote.send(()).unwrap();
            node
        });
        let in_time = written.recv_timeout(Duration::from_secs(10));
        drop(busy);
        writer.join().unwrap().export_all();
        copy.join().unwrap().unwrap();
        in_time.expect("the write went through while the shard was busy");
    });
    verify_base_copy(&dest).unwrap();
}

#[test]
fn a_damaged_shard_or_manifest_is_refused() {
    let node = MultiNode::loaded("multi-damaged");
    let dest = temp_dir("multi-damaged-dest");
    let manifest = node.copy(&dest).unwrap();
    let write = |m: &Manifest| {
        fs::write(dest.join(MANIFEST_NAME), serde_json::to_vec(m).unwrap()).unwrap();
    };
    let corrupt = || matches!(verify_base_copy(&dest), Err(BaseCopyError::Corrupt(_)));

    let mut swapped = manifest.clone();
    swapped.partitions.swap(0, 1);
    write(&swapped);
    assert!(corrupt(), "partitions out of order");
    let mut short = manifest.clone();
    short.partitions.pop();
    write(&short);
    assert!(corrupt(), "a missing partition");
    // The same with the totals adjusted, as they are when the removed
    // partition stood at 0: only the copied journal still knows its count.
    let removed = manifest.partitions[1].base_position;
    short.base_position -= removed;
    short.read_model_position -= removed;
    write(&short);
    assert!(corrupt(), "a missing partition the totals do not show");
    let mut digest = manifest.clone();
    digest.partitions[1].read_model_digest = digest.partitions[0].read_model_digest.clone();
    write(&digest);
    assert!(corrupt(), "another shard's digest");
    write(&manifest);
    verify_base_copy(&dest).unwrap();
}

/// A copy opens only with the number of partitions it was taken of, before
/// and in the middle of its adoption.
#[test]
fn the_partition_count_of_the_copy_is_required() {
    let node = MultiNode::loaded("multi-layout");
    let dest = temp_dir("multi-layout-dest");
    node.copy(&dest).unwrap();
    let (journal, db) = (dest.join("journal.jsonl"), dest.join(READ_MODEL_NAME));
    let check = |partitions| {
        let layout = StoreLayout {
            segmented: true,
            partitions,
            single_node: true,
        };
        check_store_paths(&dest, Some(&journal), Some(&db), layout)
    };
    let all = || {
        assert!(matches!(check(1), Err(BaseCopyError::Adoption(_))));
        check(2).unwrap();
        assert!(matches!(check(3), Err(BaseCopyError::Adoption(_))));
    };
    all();
    fs::remove_file(dest.join(MANIFEST_NAME)).unwrap();
    let adopting = Adopting {
        source_history_archive_id: 7,
        partitions: 2,
    };
    fs::write(
        dest.join(ADOPTING_NAME),
        serde_json::to_vec(&adopting).unwrap(),
    )
    .unwrap();
    all();
}

#[test]
fn a_copy_needs_every_shard_and_one_layout() {
    let node = MultiNode::loaded("multi-refused");
    let dest = temp_dir("multi-refused-dest");
    let copy = |shards: &[(u64, Arc<ReadStore>)]| {
        create_multi_base_copy(
            &node.shared,
            node.shared.try_checkpoint_permit().unwrap(),
            shards,
            &dest,
            &BaseCopySources::default(),
            &|_| {},
        )
    };
    let e = copy(&node.shards[..1]).unwrap_err().to_string();
    assert!(e.contains("each of the journal's 2 partitions"), "{e}");
    // The single-partition entry point does not drop a partition.
    let single = create_base_copy(
        &node.shared,
        node.shared.try_checkpoint_permit().unwrap(),
        &node.shards[0].1,
        &dest,
        &BaseCopySources::default(),
        &|_| {},
    );
    assert!(single.is_err());
    // Any one file of the single-partition layout beside this one.
    for name in [
        "snapshot.00000000000000000001.bin",
        "read-model.sqlite",
        "read-model.sqlite-wal",
        "read-model.terminal-archive.sqlite",
        "read-model.terminal-archive.sqlite-journal",
        "journal.rebase-floor",
        "journal.backfill-floor",
    ] {
        fs::write(node.dir.join(name), b"x").unwrap();
        let e = copy(&node.shards).unwrap_err().to_string();
        assert!(
            e.contains(name) && e.contains("NANOBPMN_PARTITIONS"),
            "{name}: {e}"
        );
        fs::remove_file(node.dir.join(name)).unwrap();
    }
    assert!(verify_base_copy(&dest).is_err(), "no usable copy is left");
}

/// A journal of one partition in the layout of several: a node with one
/// partition starts on the other layout, so its copy would not open.
#[test]
fn a_single_partition_in_the_layout_of_several_is_refused() {
    let dir = temp_dir("multi-one");
    let (_writer, recovery) = SharedWriter::open_segmented(&dir, &[0], 1, None).unwrap();
    let store = Arc::new(ReadStore::open(Some(&dir.join(shard_file(0)))).unwrap());
    let dest = temp_dir("multi-one-dest");
    let e = create_multi_base_copy(
        &recovery.shared,
        recovery.shared.try_checkpoint_permit().unwrap(),
        &[(0, store)],
        &dest,
        &BaseCopySources::default(),
        &|_| {},
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("1 partition(s)"), "{e}");
}

/// The single-partition recoveries refuse the copy before they adopt it, so it
/// still recovers with the right one.
#[test]
fn a_single_partition_recovery_leaves_the_copy_as_it_was() {
    use crate::basecopy_transfer::recover_pulled_copy;
    let refused = |e: io::Error| {
        let e = e.to_string();
        assert!(e.contains("recover_multi_base_copy"), "{e}");
    };
    let node = MultiNode::loaded("multi-as-single");
    let dest = temp_dir("multi-as-single-dest");
    node.copy(&dest).unwrap();
    refused(recover_base_copy(&dest, None).err().unwrap());
    refused(recover_pulled_copy(&dest, None).err().unwrap());
    // A pull resumed in the middle of its adoption: the marker stays.
    let manifest = fs::read(dest.join(MANIFEST_NAME)).unwrap();
    fs::write(dest.join(RECOVERING_NAME), &manifest).unwrap();
    let adopting = br#"{"source_history_archive_id":7,"partitions":2}"#;
    fs::write(dest.join(ADOPTING_NAME), adopting).unwrap();
    refused(recover_pulled_copy(&dest, None).err().unwrap());
    assert!(dest.join(ADOPTING_NAME).exists());
    assert_eq!(fs::read(dest.join(MANIFEST_NAME)).unwrap(), manifest);
    fs::remove_file(dest.join(ADOPTING_NAME)).unwrap();
    recover_multi_base_copy(&dest, None, no_varstore).unwrap();
}
