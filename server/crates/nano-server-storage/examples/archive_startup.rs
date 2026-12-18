//! Large-archive startup benchmark (#3120): times `DirArchive::open` over a
//! long-lived archive whose manifest lists many segments, none sealed, and
//! the background discovery that then offers each one to the sealer.
//! `open` must not scale with the archive: discovery streams the manifest on
//! the sealer thread, holding one line and one segment group at a time.
//!
//! ```bash
//! cd server && cargo run --release -p nano-server-storage --example archive_startup [SEGMENTS]
//! ```
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::io::Write;
use std::time::Instant;

use nano_server_storage::history_archive::DirArchive;

/// Manifest lines per segment (one per acknowledged eviction batch).
const LINES_PER_SEGMENT: usize = 8;

fn main() {
    let segments: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().expect("SEGMENTS must be a number"))
        .unwrap_or(20_000);
    let dir = std::env::temp_dir().join(format!("nano-archive-startup-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut manifest =
        std::io::BufWriter::new(std::fs::File::create(dir.join("manifest-p0.ndjson")).unwrap());
    for s in 0..segments {
        let file = format!("history-p0-2026-01-01-{s:06}.ndjson.gz");
        // An empty file: the seal's read-back refuses it (logged), so the
        // drain time is discovery plus one refused seal attempt per segment.
        std::fs::File::create(dir.join(&file)).unwrap();
        for b in 0..LINES_PER_SEGMENT {
            writeln!(
                manifest,
                r#"{{"file":"{file}","instances":100,"minKey":{b},"maxKey":{b},"bytes":4096,"archivedAtMs":0}}"#
            )
            .unwrap();
        }
    }
    manifest.flush().unwrap();
    drop(manifest);
    let manifest_bytes = std::fs::metadata(dir.join("manifest-p0.ndjson"))
        .unwrap()
        .len();

    let started = Instant::now();
    let archive = DirArchive::open(&dir, 0, 64 << 20).unwrap();
    let opened = started.elapsed();
    archive.flush_seals();
    let drained = started.elapsed();
    drop(archive);

    println!(
        "segments={segments} manifest_lines={} manifest_bytes={manifest_bytes}",
        segments * LINES_PER_SEGMENT
    );
    println!("open:            {opened:?}");
    println!("discovery drain: {drained:?} (background, off the startup path)");
    let _ = std::fs::remove_dir_all(&dir);
}
