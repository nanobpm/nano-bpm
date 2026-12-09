//! End-to-end archive-then-prune against a real S3-compatible service (#2270).
//!
//! An archive acknowledgement authorises an irreversible delete from the read
//! model, so the signed write path is exercised here against a real store
//! (MinIO, which verifies every SigV4 signature and payload hash) rather than
//! a mock: a pass archives each eviction batch with signed `PUT`s, the archive
//! reads every object back before acknowledging, and only then are the
//! instances pruned. The negative cases prove that a rejected signature or a
//! failed `PUT` prunes nothing.
//!
//! The store is named by `NANOBPMN_TEST_S3_ENDPOINT` (plus optional
//! `NANOBPMN_TEST_S3_ACCESS_KEY_ID` / `NANOBPMN_TEST_S3_SECRET_ACCESS_KEY`,
//! default `minioadmin`). CI starts MinIO and sets it (the `server (test)`
//! job). Without it the tests fail under CI (`CI` set) and are skipped with a
//! notice locally; start one with
//! `minio server /tmp/minio-data` and export
//! `NANOBPMN_TEST_S3_ENDPOINT=http://127.0.0.1:9000` to run them.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::PathBuf;
use std::time::Duration;

use nano_server_storage::history_archive_s3::{
    S3Archive, S3Config, amz_date, partition_batch, sign_v4,
};
use nanobpmn_engine_core::Event;
use nanobpmn_read_model::ReadStore;
use sha2::{Digest, Sha256};

const PARTITION: u64 = 3;

/// The store under test, or `None` (local run without one).
fn endpoint() -> Option<(String, String, String)> {
    match std::env::var("NANOBPMN_TEST_S3_ENDPOINT") {
        Ok(ep) if !ep.is_empty() => {
            let key = std::env::var("NANOBPMN_TEST_S3_ACCESS_KEY_ID")
                .unwrap_or_else(|_| "minioadmin".into());
            let secret = std::env::var("NANOBPMN_TEST_S3_SECRET_ACCESS_KEY")
                .unwrap_or_else(|_| "minioadmin".into());
            Some((ep.trim_end_matches('/').to_string(), key, secret))
        }
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "NANOBPMN_TEST_S3_ENDPOINT must be set in CI: the S3 archive \
                 end-to-end tests must not pass vacuously"
            );
            eprintln!("NANOBPMN_TEST_S3_ENDPOINT unset; skipping the S3 end-to-end test");
            None
        }
    }
}

fn unique(tag: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("nano-{tag}-{}-{nanos}", std::process::id())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Creates `bucket` with a signed `PUT /<bucket>` (path style).
fn create_bucket(ep: &str, key: &str, secret: &str, bucket: &str) {
    let url = reqwest::Url::parse(&format!("{ep}/{bucket}")).unwrap();
    let host = match url.port() {
        Some(p) => format!("{}:{p}", url.host_str().unwrap()),
        None => url.host_str().unwrap().to_string(),
    };
    let empty = hex(&Sha256::digest(b""));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let date = amz_date(now);
    let headers = vec![
        ("host".to_string(), host),
        ("x-amz-content-sha256".to_string(), empty.clone()),
        ("x-amz-date".to_string(), date.clone()),
    ];
    let auth = sign_v4(
        "PUT",
        url.path(),
        "",
        &headers,
        &empty,
        &date,
        "us-east-1",
        key,
        secret,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let status = rt.block_on(async {
        nano_tls::reqwest_client()
            .put(url)
            .header("authorization", auth)
            .header("x-amz-content-sha256", empty)
            .header("x-amz-date", date)
            .send()
            .await
            .unwrap()
            .status()
    });
    assert!(status.is_success(), "create bucket {bucket}: {status}");
}

fn cfg(ep: &str, key: &str, secret: &str, bucket: &str) -> S3Config {
    S3Config {
        endpoint: ep.to_string(),
        bucket: bucket.to_string(),
        region: "us-east-1".to_string(),
        prefix: "it".to_string(),
        access_key_id: key.to_string(),
        secret_access_key: secret.to_string(),
        session_token: None,
        path_style: true,
        max_attempts: 2,
    }
}

/// A file-backed read model holding `n` completed instances (keys `1..=n`).
struct Store {
    store: ReadStore,
    path: PathBuf,
}

impl Store {
    fn seeded(tag: &str, n: u64) -> Self {
        let path = std::env::temp_dir().join(format!("{}.sqlite", unique(tag)));
        let store = ReadStore::open(Some(&path)).unwrap();
        for k in 1..=n {
            let created = Event::ProcessInstanceCreated {
                instance_key: k,
                process_id: if k % 2 == 0 { "order" } else { "invoice" }.to_string(),
                variables: std::collections::BTreeMap::new(),
                created_at: 0,
                tags: Vec::new(),
                business_id: None,
                process_definition_key: 0,
                version: 0,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
            };
            let done = Event::ProcessInstanceCompleted { instance_key: k };
            store.export(&[&created, &done]).unwrap();
        }
        Self { store, path }
    }

    fn present(&self, n: u64) -> usize {
        (1..=n)
            .filter(|k| self.store.process_instance(*k).is_some())
            .count()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        for ext in ["sqlite", "sqlite-wal", "sqlite-shm"] {
            std::fs::remove_file(self.path.with_extension(ext)).ok();
        }
    }
}

/// Runs one prune pass with `archive` as the acknowledgement hook, returning
/// the pass result and every line handed to the hook.
fn prune_through(s: &Store, archive: &mut S3Archive) -> (Result<usize, String>, Vec<String>, u64) {
    let now = 1_795_262_400_000;
    let mut conn = s.store.prune_connection().unwrap().expect("file-backed");
    let mut offered = Vec::new();
    let mut hook = |lines: &[String]| -> std::io::Result<()> {
        offered.extend_from_slice(lines);
        archive.append(lines, now)
    };
    let r = s
        .store
        .adaptive_prune_once(&mut conn, 1, 1, 64, 4096, Some(&mut hook))
        .map(|sum| sum.count)
        .map_err(|e| e.to_string());
    (r, offered, now)
}

#[test]
fn signed_archive_is_read_back_intact_before_prune() {
    let Some((ep, key, secret)) = endpoint() else {
        return;
    };
    let bucket = unique("ok");
    create_bucket(&ep, &key, &secret, &bucket);
    let cfg = cfg(&ep, &key, &secret, &bucket);
    let mut archive = S3Archive::new(cfg.clone(), PARTITION, Duration::from_secs(10)).unwrap();
    let s = Store::seeded("ok", 4);
    assert_eq!(s.present(4), 4);

    let (r, offered, now) = prune_through(&s, &mut archive);
    assert_eq!(r, Ok(4), "every instance is archived, then pruned");
    assert_eq!(s.present(4), 0);
    assert_eq!(offered.len(), 4);

    // Every object is in the bucket, byte-for-byte the records that were
    // pruned, under its content-addressed key.
    let objects = partition_batch(&offered, &cfg.prefix, PARTITION, now);
    assert!(objects.len() >= 2, "one object per definition");
    let mut restored = Vec::new();
    for obj in &objects {
        let stored = archive.read_object(&obj.key).unwrap();
        let ndjson = String::from_utf8(zstd::decode_all(&stored[..]).unwrap()).unwrap();
        let expected: String = obj.lines.iter().map(|l| format!("{l}\n")).collect();
        assert_eq!(ndjson, expected, "{}", obj.key);
        // The key's digest is the content checksum of what was stored.
        let digest = hex(&Sha256::digest(ndjson.as_bytes())[..16]);
        assert!(
            obj.key.ends_with(&format!("-{digest}.ndjson.zst")),
            "{}",
            obj.key
        );
        restored.extend(ndjson.lines().map(str::to_string));
    }
    restored.sort();
    let mut offered = offered;
    offered.sort();
    assert_eq!(
        restored, offered,
        "nothing pruned is missing from the bucket"
    );
}

#[test]
fn bad_signature_prunes_nothing() {
    let Some((ep, key, secret)) = endpoint() else {
        return;
    };
    let bucket = unique("badsig");
    create_bucket(&ep, &key, &secret, &bucket);
    let wrong = cfg(&ep, &key, &format!("{secret}-wrong"), &bucket);
    let mut archive = S3Archive::new(wrong, PARTITION, Duration::from_secs(10)).unwrap();
    let s = Store::seeded("badsig", 3);

    let (r, offered, now) = prune_through(&s, &mut archive);
    let err = r.unwrap_err();
    assert!(err.contains("403"), "{err}");
    assert_eq!(s.present(3), 3, "a rejected signature must prune nothing");

    // And nothing landed in the bucket.
    let good = S3Archive::new(
        cfg(&ep, &key, &secret, &bucket),
        PARTITION,
        Duration::from_secs(10),
    )
    .unwrap();
    for obj in partition_batch(&offered, "it", PARTITION, now) {
        assert!(good.read_object(&obj.key).is_err(), "{}", obj.key);
    }
}

#[test]
fn failed_put_prunes_nothing() {
    let Some((ep, key, secret)) = endpoint() else {
        return;
    };
    // A bucket that does not exist: every signed PUT fails (404).
    let missing = unique("missing");
    let mut archive = S3Archive::new(
        cfg(&ep, &key, &secret, &missing),
        PARTITION,
        Duration::from_secs(10),
    )
    .unwrap();
    let s = Store::seeded("failput", 3);

    let (r, _, _) = prune_through(&s, &mut archive);
    assert!(r.is_err(), "a failed PUT must fail the pass");
    assert_eq!(s.present(3), 3, "a failed PUT must prune nothing");
}
