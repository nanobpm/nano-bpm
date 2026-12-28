//! What a power loss leaves of the periodic journal compaction (#4694).
//!
//! The read model commits without a sync, so a power loss rewinds it to its
//! last sync. The compaction loops may remove only events that it still has
//! then: nothing else can project the removed ones again.

use nano_server_storage::basecopy;

use super::*;

/// The shortest interval that the server accepts.
const SNAPSHOT: (&str, &str) = ("NANOBPMN_SNAPSHOT_INTERVAL_MS", "1000");

/// The read-model file of each partition.
fn databases(dir: &Path, partitions: u64) -> Vec<PathBuf> {
    (0..partitions)
        .map(|p| {
            nano_server_storage::readstore::shard_db_path(
                Some(&dir.join("read-model.sqlite")),
                p,
                partitions == 1,
            )
            .unwrap()
        })
        .collect()
}

/// The journal segments that a power loss would leave in `dir`.
fn durable_segments(hosts: &Hosts, dir: &Path) -> BTreeSet<String> {
    let listing = hosts.shadow.join("dirs").join(inode(dir));
    let names = fs::read_to_string(listing).unwrap_or_default();
    let names = names.lines().filter_map(|l| l.splitn(3, ' ').nth(2));
    let segments = names.filter(|n| n.starts_with("journal.seg.") && n.ends_with(".jsonl"));
    segments.map(String::from).collect()
}

/// Cuts the power once the periodic loop has compacted some of the journal.
/// Every partition's read model must then reach the journal that is left, and
/// a restart must serve the whole history.
fn cut_after_a_compaction(tag: &str, env: &[(&str, &str)], partitions: u64) {
    let hosts = Hosts::new(tag);
    let dir = hosts.source_dir();
    let mut all = vec![SNAPSHOT, SEAL];
    all.extend_from_slice(env);
    let mut source = hosts.source(&all);
    let mut acked = create_n(source.port, 5);
    let mut seen = BTreeSet::new();
    until("a compaction is durable", || {
        acked.insert(create_large(source.port));
        std::thread::sleep(Duration::from_millis(100));
        let now = durable_segments(&hosts, &dir);
        let removed = !seen.is_subset(&now);
        seen.extend(now);
        removed
    });
    source.kill();
    hosts.lose_power(&dir);

    // What the journal can still project, per partition.
    let copy = dir.with_extension("inspected");
    copy_dir(&dir, &copy);
    let starts = if partitions == 1 {
        vec![seglog::recover(&copy).unwrap().1.first_index]
    } else {
        let owned: Vec<u64> = (0..partitions).collect();
        seglog::recover_multi(&copy, &owned, owned.len(), None)
            .unwrap()
            .pp_base
    };
    assert!(
        starts.iter().any(|s| *s > 0),
        "nothing compacted: {starts:?}"
    );
    for (db, start) in databases(&copy, partitions).iter().zip(starts) {
        let position = basecopy::exported_position(db).unwrap_or(0);
        assert!(
            position >= start,
            "{}: rewound to {position}, but the journal starts at {start}",
            db.display()
        );
    }
    fs::remove_dir_all(&copy).unwrap();

    let source = hosts.source(&all);
    holds_all(source.port, &acked);
}

#[test]
fn a_compaction_never_passes_what_the_read_model_keeps() {
    cut_after_a_compaction("compact", &[], 1);
}

#[test]
fn a_compaction_of_partitions_never_passes_what_each_read_model_keeps() {
    // A standby source has a single partition.
    let env = [
        ("NANOBPMN_PARTITIONS", "2"),
        ("NANOBPMN_STANDBY_SOURCE", "0"),
    ];
    cut_after_a_compaction("compact-multi", &env, 2);
}
