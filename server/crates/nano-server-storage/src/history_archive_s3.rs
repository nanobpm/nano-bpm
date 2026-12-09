//! S3-compatible object-storage target for archive-then-prune retention
//! (#2270).
//!
//! Works with AWS S3 and any S3-compatible store (Cloudflare R2, Backblaze B2,
//! MinIO, Ceph RGW). It plugs into the same acknowledged-before-delete hook as
//! the directory and nano-exporter targets (`nanobpmn_read_model::ArchiveHook`):
//! [`S3Archive::append`] returns `Ok` only once **every** object of the batch
//! was acknowledged: a 2xx `PUT` **and** a signed read-back `GET` whose bytes
//! hash to what was sent (and whose `ETag` matches the `PUT`'s, when the store
//! returns one), so the read model deletes nothing the bucket has not
//! durably stored and served back intact. Any failure rolls the eviction back and it is
//! retried on a later pass.
//!
//! # Layout
//!
//! Each eviction batch is split by partition key and written as one
//! zstd-compressed NDJSON object per key (records are byte-identical to the
//! lines of a directory segment, so every target carries the same versioned
//! record format):
//!
//! ```text
//! <prefix>/date=YYYY-MM-DD/processDefinitionId=<id>/p<partition>-<digest>.ndjson.zst
//! ```
//!
//! `<digest>` is the first 128 bits (hex) of the SHA-256 of the object's
//! NDJSON content, so a key is content-addressed: two writers sharing a
//! bucket, prefix and partition can never overwrite each other's *different*
//! batches, and re-uploading the same group (a retry, or a rolled-back
//! eviction re-offered later) rewrites the same object instead of adding a
//! duplicate.
//!
//! `date` is the UTC day the instance **started** (`start_date_ms` of its
//! `process_instances` row), so a record always lands in the same partition no
//! matter when it is evicted. A record without one falls back to the archive
//! day. The Hive-style `key=value` directories let DuckDB
//! (`read_json('s3://…/**/*.ndjson.zst', hive_partitioning=true)`), Athena and
//! ClickHouse prune by date and process definition.
//!
//! # Delivery
//!
//! Each `PUT` is signed with AWS Signature V4 and retried with exponential
//! backoff on transport errors, `429` and `5xx`; other statuses fail at once
//! (a wrong credential or bucket is configuration, not a transient fault).
//! Retries reuse the same object key, so a retried PUT overwrites rather than
//! duplicates. The archive remembers (bounded) which keys were already
//! acknowledged, so when a batch is re-offered after a failure or a
//! `BoundedArchive` timeout, the objects it already wrote are skipped and only
//! the remainder is uploaded: progress is kept across calls. A group whose
//! membership changed gets a new key, so duplicates are possible and loss is
//! not. Consumers dedupe on `instanceKey`,
//! as with the directory target.

use std::collections::BTreeMap;
use std::io;
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::history_archive::utc_day;

/// Environment variable whose presence selects the object-storage target.
pub const ENV_BUCKET: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_BUCKET";
/// Endpoint URL (`https://s3.<region>.amazonaws.com`, an R2/B2/MinIO URL).
pub const ENV_ENDPOINT: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_ENDPOINT";
/// Signing region (default `us-east-1`; R2 uses `auto`).
pub const ENV_REGION: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_REGION";
/// Key prefix inside the bucket (default `nanobpm-history`).
pub const ENV_PREFIX: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_PREFIX";
/// Access key id (falls back to `AWS_ACCESS_KEY_ID`).
pub const ENV_ACCESS_KEY_ID: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_ACCESS_KEY_ID";
/// Secret access key (falls back to `AWS_SECRET_ACCESS_KEY`).
pub const ENV_SECRET_ACCESS_KEY: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_SECRET_ACCESS_KEY";
/// Optional session token (falls back to `AWS_SESSION_TOKEN`).
pub const ENV_SESSION_TOKEN: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_SESSION_TOKEN";
/// `true` (the default) for path-style URLs (`<endpoint>/<bucket>/<key>`),
/// which MinIO and most S3-compatibles need; `false` for virtual-hosted style.
pub const ENV_PATH_STYLE: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_PATH_STYLE";
/// Maximum PUT attempts per object (default [`DEFAULT_MAX_ATTEMPTS`]).
pub const ENV_MAX_ATTEMPTS: &str = "NANOBPMN_HISTORY_ARCHIVE_S3_MAX_ATTEMPTS";

/// Default attempts per object (one try plus retries).
pub const DEFAULT_MAX_ATTEMPTS: u32 = 5;
/// Default key prefix.
pub const DEFAULT_PREFIX: &str = "nanobpm-history";
/// Default signing region.
pub const DEFAULT_REGION: &str = "us-east-1";
/// First retry backoff; doubled per attempt up to [`MAX_BACKOFF`].
pub const BASE_BACKOFF: Duration = Duration::from_millis(200);
/// Backoff ceiling.
pub const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// zstd level: the default trades well between ratio and CPU on JSON.
const ZSTD_LEVEL: i32 = 3;

/// Resolved object-storage target configuration.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Config {
    /// Endpoint base URL, without a trailing slash.
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    /// Key prefix, without leading or trailing slashes (may be empty).
    pub prefix: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub path_style: bool,
    pub max_attempts: u32,
}

impl std::fmt::Debug for S3Config {
    // Never print credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field(
                "endpoint",
                &crate::remote_sink::redact_endpoint(&self.endpoint),
            )
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.prefix)
            .field("path_style", &self.path_style)
            .field("max_attempts", &self.max_attempts)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "s3://{}/{} via {}",
            self.bucket,
            self.prefix,
            crate::remote_sink::redact_endpoint(&self.endpoint)
        )
    }
}

/// True when any `/`-separated segment of `path` is a dot segment (`.`/`..`,
/// including the percent-encoded `%2e` spellings) that a WHATWG URL parser
/// collapses, so the transmitted path would differ from the signed one.
fn has_dot_segment(path: &str) -> bool {
    path.split('/').any(|seg| {
        let s = seg.to_ascii_lowercase().replace("%2e", ".");
        s == "." || s == ".."
    })
}

impl S3Config {
    /// Resolves the configuration from environment-style lookups (`get` is
    /// `std::env::var(..).ok()` in production; tests pass a map). `Ok(None)`
    /// when no bucket is set (the target is not configured); `Err` when a
    /// bucket is set but the rest is incomplete, so a half-configured target
    /// fails at startup instead of silently not archiving.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, String> {
        let val = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let Some(bucket) = val(ENV_BUCKET) else {
            return Ok(None);
        };
        let region = val(ENV_REGION)
            .or_else(|| val("AWS_REGION"))
            .unwrap_or_else(|| DEFAULT_REGION.to_string());
        let endpoint = val(ENV_ENDPOINT)
            .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"))
            .trim_end_matches('/')
            .to_string();
        if !(endpoint.starts_with("http://") || endpoint.starts_with("https://")) {
            return Err(format!("{ENV_ENDPOINT} must be an http(s) URL"));
        }
        // The endpoint is signed verbatim (SigV4 canonical URI + Host), so it
        // must be exactly what the HTTP client transmits: no userinfo, query
        // or fragment (also keeps secrets out of logs), and no dot segments,
        // which the WHATWG parser would collapse after signing.
        let parsed = reqwest::Url::parse(&endpoint)
            .map_err(|e| format!("{ENV_ENDPOINT} is not a valid URL: {e}"))?;
        if !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || endpoint.contains('?')
            || endpoint.contains('#')
        {
            return Err(format!(
                "{ENV_ENDPOINT} must not carry credentials, a query or a fragment"
            ));
        }
        let endpoint_path = endpoint
            .split_once("://")
            .map(|(_, rest)| rest.split_once('/').map_or("", |(_, p)| p))
            .unwrap_or("");
        // Fail closed on any path the parser would rewrite (dot segments,
        // `\\` treated as `/`, re-encoding): the signed raw path must equal
        // the parsed path the client actually sends.
        if has_dot_segment(endpoint_path)
            || endpoint_path.contains('\\')
            || endpoint_path.contains('%')
            || parsed.path().trim_matches('/') != endpoint_path.trim_matches('/')
        {
            return Err(format!(
                "{ENV_ENDPOINT} path must not contain . or .. segments, backslashes or percent-escapes"
            ));
        }
        let access_key_id = val(ENV_ACCESS_KEY_ID)
            .or_else(|| val("AWS_ACCESS_KEY_ID"))
            .ok_or_else(|| format!("{ENV_BUCKET} is set but {ENV_ACCESS_KEY_ID} is not"))?;
        let secret_access_key = val(ENV_SECRET_ACCESS_KEY)
            .or_else(|| val("AWS_SECRET_ACCESS_KEY"))
            .ok_or_else(|| format!("{ENV_BUCKET} is set but {ENV_SECRET_ACCESS_KEY} is not"))?;
        let session_token = val(ENV_SESSION_TOKEN).or_else(|| val("AWS_SESSION_TOKEN"));
        let path_style = match val(ENV_PATH_STYLE).map(|v| v.to_ascii_lowercase()) {
            None => true,
            Some(v) if matches!(v.as_str(), "1" | "true" | "yes") => true,
            Some(v) if matches!(v.as_str(), "0" | "false" | "no") => false,
            Some(v) => return Err(format!("{ENV_PATH_STYLE}={v} is not a boolean")),
        };
        let max_attempts = match val(ENV_MAX_ATTEMPTS) {
            None => DEFAULT_MAX_ATTEMPTS,
            Some(v) => v
                .parse::<u32>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("{ENV_MAX_ATTEMPTS}={v} is not a positive integer"))?,
        };
        let prefix = val(ENV_PREFIX)
            .unwrap_or_else(|| DEFAULT_PREFIX.to_string())
            .trim_matches('/')
            .to_string();
        if has_dot_segment(&prefix) {
            return Err(format!("{ENV_PREFIX} must not contain . or .. segments"));
        }
        if has_dot_segment(&bucket) || bucket.contains('/') {
            return Err(format!("{ENV_BUCKET} must be a single bucket name"));
        }
        Ok(Some(Self {
            endpoint,
            bucket,
            region,
            prefix,
            access_key_id,
            secret_access_key,
            session_token,
            path_style,
            max_attempts,
        }))
    }

    /// Resolves the configuration from the process environment.
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// `(url, host, canonical_uri)` for `key`.
    fn locate(&self, key: &str) -> (String, String, String) {
        let (scheme, rest) = self
            .endpoint
            .split_once("://")
            .unwrap_or(("https", self.endpoint.as_str()));
        let (authority, base_path) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, ""),
        };
        let encoded_key = uri_encode(key, false);
        if self.path_style {
            let path = format!(
                "{base_path}/{}/{encoded_key}",
                uri_encode(&self.bucket, true)
            );
            (
                format!("{scheme}://{authority}{path}"),
                authority.to_string(),
                path,
            )
        } else {
            let host = format!("{}.{authority}", self.bucket);
            let path = format!("{base_path}/{encoded_key}");
            (format!("{scheme}://{host}{path}"), host, path)
        }
    }
}

/// The `Host` value reqwest will actually transmit for `url`: the parsed
/// host plus the port only when it is not the scheme's default (an explicit
/// `:443` on `https` is normalised away, so signing it would break SigV4).
fn signed_host(url: &str) -> Result<String, String> {
    let u = reqwest::Url::parse(url).map_err(|e| format!("invalid S3 URL: {e}"))?;
    let host = u.host_str().ok_or("S3 URL has no host")?;
    Ok(match u.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_string(),
    })
}

/// One object of a batch: its key and the NDJSON lines it holds.
#[derive(Debug, PartialEq, Eq)]
pub struct PartitionedObject<'a> {
    pub key: String,
    pub lines: Vec<&'a String>,
}

/// Groups `lines` by `(start day, processDefinitionId)` into one object each,
/// in a stable order, keyed under `prefix`. Pure, so the partitioning is
/// unit-testable without a bucket.
pub fn partition_batch<'a>(
    lines: &'a [String],
    prefix: &str,
    partition: u64,
    now_ms: u64,
) -> Vec<PartitionedObject<'a>> {
    let mut groups: BTreeMap<(String, String), Vec<&'a String>> = BTreeMap::new();
    for line in lines {
        let (day_ms, def) = record_partition(line);
        let day = utc_day(day_ms.unwrap_or(now_ms));
        let date = format!("{}-{}-{}", &day[..4], &day[4..6], &day[6..]);
        let def = encode_segment(def.as_deref());
        groups.entry((date, def)).or_default().push(line);
    }
    groups
        .into_iter()
        .map(|((date, def), lines)| {
            let digest = content_digest(&lines);
            let leaf =
                format!("date={date}/processDefinitionId={def}/p{partition}-{digest}.ndjson.zst");
            let key = if prefix.is_empty() {
                leaf
            } else {
                format!("{prefix}/{leaf}")
            };
            PartitionedObject { key, lines }
        })
        .collect()
}

/// First 128 bits (hex) of the SHA-256 of the object's lines, each
/// newline-terminated: a content address for the object key.
fn content_digest(lines: &[&String]) -> String {
    let mut h = Sha256::new();
    for l in lines {
        h.update(l.as_bytes());
        h.update(b"\n");
    }
    hex(&h.finalize()[..16])
}

/// Upper bound on remembered acknowledged keys; the set is cleared when full
/// (forgetting only costs an idempotent re-PUT of identical content).
const ACKED_KEYS_CAP: usize = 16_384;

/// The partition fields of one archived record: its instance's start time and
/// process definition id, from `tables.process_instances[0]`.
fn record_partition(line: &str) -> (Option<u64>, Option<String>) {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else {
        return (None, None);
    };
    let row = v
        .get("tables")
        .and_then(|t| t.get("process_instances"))
        .and_then(|r| r.get(0));
    let start = row
        .and_then(|r| r.get("start_date_ms"))
        .and_then(serde_json::Value::as_u64);
    let def = row
        .and_then(|r| r.get("process_definition_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    (start, def)
}

/// Partition value for a record with no (or an empty) process definition id,
/// Hive's own null-partition spelling.
const DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Encodes a process definition id as one key segment, reversibly and
/// collision-free: `[A-Za-z0-9_-]` stay as they are and every other byte
/// (including `.`, `%`, `/`, `=` and non-ASCII UTF-8) becomes `%XX`, the
/// escaping Hive-style partition discovery decodes. Distinct ids therefore
/// always land in distinct directories (`ordér` -> `ord%C3%A9r`, `ord_r`
/// stays `ord_r`). A missing/empty id uses [`DEFAULT_PARTITION`]; a real id
/// equal to it has its first `_` escaped so the two never meet.
fn encode_segment(s: Option<&str>) -> String {
    let s = match s {
        None | Some("") => return DEFAULT_PARTITION.to_string(),
        Some(s) => s,
    };
    let reserved = s == DEFAULT_PARTITION;
    let mut out = String::with_capacity(s.len());
    for (i, b) in s.bytes().enumerate() {
        let keep = b.is_ascii_alphanumeric() || b == b'-' || (b == b'_' && !(reserved && i == 0));
        if keep {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Compresses `lines` as one zstd frame of NDJSON.
pub fn encode_object(lines: &[&String]) -> io::Result<Vec<u8>> {
    let mut raw = Vec::new();
    for l in lines {
        raw.extend_from_slice(l.as_bytes());
        raw.push(b'\n');
    }
    zstd::bulk::compress(&raw, ZSTD_LEVEL)
}

/// The outcome of one PUT attempt, as the retry policy sees it.
#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    Ok,
    Retryable(String),
    Fatal(String),
}

fn classify_status(status: u16) -> Attempt {
    match status {
        200..=299 => Attempt::Ok,
        429 | 500..=599 => Attempt::Retryable(format!("object storage returned {status}")),
        _ => Attempt::Fatal(format!(
            "object storage returned {status}; check bucket, endpoint and credentials"
        )),
    }
}

/// Backoff before retry number `retry` (1-based): `BASE_BACKOFF * 2^(retry-1)`,
/// capped at [`MAX_BACKOFF`].
pub fn backoff(retry: u32) -> Duration {
    let shift = retry.saturating_sub(1).min(16);
    BASE_BACKOFF.saturating_mul(1u32 << shift).min(MAX_BACKOFF)
}

/// An archive target writing each eviction batch to an S3-compatible bucket.
/// Wrap it in a [`crate::history_archive::BoundedArchive`] (see
/// [`crate::history_archive::BoundedArchive::s3`]).
pub struct S3Archive {
    cfg: S3Config,
    partition: u64,
    timeout: Duration,
    /// Keys already acknowledged by the bucket, kept across calls so a
    /// re-offered batch resumes instead of restarting (bounded).
    acked: std::collections::BTreeSet<String>,
    client: reqwest::Client,
    rt: tokio::runtime::Runtime,
    sleep: fn(Duration),
}

impl S3Archive {
    /// Builds the client. Each PUT is bounded by `timeout`.
    pub fn new(cfg: S3Config, partition: u64, timeout: Duration) -> io::Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let client = {
            let _guard = rt.enter();
            nano_tls::reqwest_client_builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(io::Error::other)?
        };
        Ok(Self {
            cfg,
            partition,
            timeout,
            acked: std::collections::BTreeSet::new(),
            client,
            rt,
            sleep: std::thread::sleep,
        })
    }

    /// Writes one eviction batch; `Ok` only once every object is acknowledged.
    pub fn append(&mut self, lines: &[String], now_ms: u64) -> io::Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        for obj in partition_batch(lines, &self.cfg.prefix, self.partition, now_ms) {
            if self.acked.contains(&obj.key) {
                continue;
            }
            let body = encode_object(&obj.lines)?;
            self.put_with_retry(&obj.key, body)?;
            if self.acked.len() >= ACKED_KEYS_CAP {
                self.acked.clear();
            }
            self.acked.insert(obj.key);
        }
        Ok(())
    }

    fn put_with_retry(&mut self, key: &str, body: Vec<u8>) -> io::Result<()> {
        let len = body.len() as u64;
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let outcome = self.put_once(key, body.clone());
            match outcome {
                Attempt::Ok => {
                    crate::metrics::record_history_archive_uploaded_bytes(len);
                    return Ok(());
                }
                Attempt::Fatal(e) => return Err(io::Error::other(e)),
                Attempt::Retryable(e) if attempt >= self.cfg.max_attempts => {
                    return Err(io::Error::other(format!(
                        "{e} (gave up after {attempt} attempts)"
                    )));
                }
                Attempt::Retryable(e) => {
                    tracing::debug!(
                        partition = self.partition,
                        attempt,
                        "history archive PUT failed ({e}); retrying"
                    );
                    crate::metrics::record_history_archive_retry();
                    (self.sleep)(backoff(attempt));
                }
            }
        }
    }

    /// One store attempt: a signed `PUT`, then a signed `GET` of the same key
    /// whose bytes (and `ETag`, when the store returns one) must match what was
    /// sent. A `2xx` on the `PUT` alone is **not** an acknowledgement: the
    /// eviction it authorises is irreversible, so the object must be read back
    /// intact first ([`verify_readback`]).
    fn put_once(&self, key: &str, body: Vec<u8>) -> Attempt {
        let payload_hash = hex(&Sha256::digest(&body));
        let put = match self.send("PUT", key, body) {
            Ok(r) => r,
            Err(a) => return a,
        };
        match classify_status(put.status) {
            Attempt::Ok => {}
            other => return other,
        }
        let get = match self.send("GET", key, Vec::new()) {
            Ok(r) => r,
            Err(a) => return a,
        };
        verify_readback(&payload_hash, put.etag.as_deref(), &get)
    }

    /// Reads back the object stored under `key` (a signed `GET`): its raw
    /// stored bytes (the zstd frame written by [`Self::append`]).
    pub fn read_object(&self, key: &str) -> io::Result<Vec<u8>> {
        match self.send("GET", key, Vec::new()) {
            Ok(r) if (200..300).contains(&r.status) => Ok(r.body),
            Ok(r) => Err(io::Error::other(format!(
                "object storage returned {} reading back an object",
                r.status
            ))),
            Err(Attempt::Retryable(e) | Attempt::Fatal(e)) => Err(io::Error::other(e)),
            Err(Attempt::Ok) => Err(io::Error::other("unreachable read-back outcome")),
        }
    }

    /// Sends one SigV4-signed request for `key`. `Err` carries the attempt
    /// outcome of a request that never produced a response.
    fn send(&self, method: &str, key: &str, body: Vec<u8>) -> Result<Response, Attempt> {
        let (url, _, path) = self.cfg.locate(key);
        let host = signed_host(&url).map_err(Attempt::Fatal)?;
        let payload_hash = hex(&Sha256::digest(&body));
        // Sign with the wall clock at send time, not the batch stamp: a
        // retried request must stay inside S3's 15-minute skew window.
        let amz_date = amz_date(unix_now_ms());
        let mut headers: Vec<(String, String)> = vec![
            ("host".into(), host),
            ("x-amz-content-sha256".into(), payload_hash.clone()),
            ("x-amz-date".into(), amz_date.clone()),
        ];
        if let Some(t) = &self.cfg.session_token {
            headers.push(("x-amz-security-token".into(), t.clone()));
        }
        let auth = sign_v4(
            method,
            &path,
            "",
            &headers,
            &payload_hash,
            &amz_date,
            &self.cfg.region,
            &self.cfg.access_key_id,
            &self.cfg.secret_access_key,
        );
        let mut req = if method == "PUT" {
            self.client
                .put(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
                .header("content-encoding", "zstd")
                .body(body)
        } else {
            self.client.get(&url)
        }
        .timeout(self.timeout)
        .header(reqwest::header::AUTHORIZATION, auth);
        for (k, v) in &headers {
            if k != "host" {
                req = req.header(k.as_str(), v.as_str());
            }
        }
        self.rt
            .block_on(async move {
                let resp = req.send().await?;
                let status = resp.status().as_u16();
                let etag = resp
                    .headers()
                    .get(reqwest::header::ETAG)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let body = resp.bytes().await?.to_vec();
                Ok::<_, reqwest::Error>(Response { status, etag, body })
            })
            // Strip the URL from the error: callers log it.
            .map_err(|e| Attempt::Retryable(e.without_url().to_string()))
    }
}

/// The parts of an object-storage response the archive inspects.
#[derive(Debug)]
struct Response {
    status: u16,
    etag: Option<String>,
    body: Vec<u8>,
}

/// Decides whether a `PUT` is acknowledged from its read-back `GET`: the
/// `GET` must succeed, its bytes must hash to `sent_sha256` (hex), and when
/// both the `PUT` and the `GET` carried an `ETag` they must be equal. Anything
/// else is retryable (a store that is not yet read-after-write consistent, or
/// a corrupted write, is re-PUT under the same key); a `4xx` other than `404`
/// is configuration and fatal. Pure, so the acknowledgement rule is
/// unit-testable without a bucket.
fn verify_readback(sent_sha256: &str, put_etag: Option<&str>, get: &Response) -> Attempt {
    match get.status {
        200..=299 => {}
        404 => {
            return Attempt::Retryable(
                "object storage acknowledged the PUT but the object is not readable yet (404)"
                    .into(),
            );
        }
        s => {
            return match classify_status(s) {
                Attempt::Ok => Attempt::Ok,
                Attempt::Retryable(e) => Attempt::Retryable(format!("read-back: {e}")),
                Attempt::Fatal(e) => Attempt::Fatal(format!("read-back: {e}")),
            };
        }
    }
    let got = hex(&Sha256::digest(&get.body));
    if got != sent_sha256 {
        return Attempt::Retryable(format!(
            "read-back content mismatch (sent sha256 {sent_sha256}, stored {got})"
        ));
    }
    if let (Some(p), Some(g)) = (put_etag, get.etag.as_deref())
        && p != g
    {
        return Attempt::Retryable(format!("read-back ETag mismatch (PUT {p}, GET {g})"));
    }
    Attempt::Ok
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// `YYYYMMDDTHHMMSSZ` for `ms`.
pub fn amz_date(ms: u64) -> String {
    let secs = (ms / 1000) % 86_400;
    format!(
        "{}T{:02}{:02}{:02}Z",
        utc_day(ms),
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    )
}

/// AWS SigV4 URI encoding: unreserved characters pass through, everything else
/// becomes `%XX`. `/` is kept (object keys are paths) unless `encode_slash`.
fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'-' | b'_' | b'.' | b'~')
            || (b == b'/' && !encode_slash)
        {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// HMAC-SHA256 (RFC 2104).
fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut k = [0u8; BLOCK];
    if key.len() > BLOCK {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    let inner = Sha256::new()
        .chain_update(ipad)
        .chain_update(msg)
        .finalize();
    Sha256::new()
        .chain_update(opad)
        .chain_update(inner)
        .finalize()
        .into()
}

/// The SigV4 `Authorization` header value for an S3 request. `headers` are
/// the signed headers (lowercase names); `canonical_uri` is already
/// URI-encoded; `query` is the canonical query string (empty for PUT).
#[allow(clippy::too_many_arguments)]
pub fn sign_v4(
    method: &str,
    canonical_uri: &str,
    query: &str,
    headers: &[(String, String)],
    payload_hash: &str,
    amz_date: &str,
    region: &str,
    access_key_id: &str,
    secret_access_key: &str,
) -> String {
    let mut sorted: Vec<(String, String)> = headers
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    sorted.sort();
    let canonical_headers: String = sorted.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers = sorted
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let date = amz_date.get(..8).unwrap_or(amz_date);
    let scope = format!("{date}/{region}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex(&Sha256::digest(canonical_request.as_bytes()))
    );
    let k_date = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn hmac_matches_rfc4231_case_2() {
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex(&mac),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    /// The AWS-documented SigV4 example for S3 (GET Object with a Range header).
    #[test]
    fn sigv4_matches_aws_documented_example() {
        let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let headers = vec![
            (
                "host".to_string(),
                "examplebucket.s3.amazonaws.com".to_string(),
            ),
            ("range".to_string(), "bytes=0-9".to_string()),
            ("x-amz-content-sha256".to_string(), empty.to_string()),
            ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
        ];
        let auth = sign_v4(
            "GET",
            "/test.txt",
            "",
            &headers,
            empty,
            "20130524T000000Z",
            "us-east-1",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    /// The AWS-documented SigV4 example for S3 `PUT Object` with a signed
    /// payload ("Example: PUT Object", Signature Calculations for the
    /// Authorization Header: Transferring Payload in a Single Chunk): the
    /// payload hash, the URI encoding of the key and the signature of the
    /// write path are all pinned to AWS's published values.
    #[test]
    fn sigv4_matches_aws_documented_put_example() {
        let payload = b"Welcome to Amazon S3.";
        let payload_hash = hex(&Sha256::digest(payload));
        assert_eq!(
            payload_hash,
            "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072"
        );
        let uri = format!("/{}", uri_encode("test$file.text", false));
        assert_eq!(uri, "/test%24file.text");
        let headers = vec![
            (
                "date".to_string(),
                "Fri, 24 May 2013 00:00:00 GMT".to_string(),
            ),
            (
                "host".to_string(),
                "examplebucket.s3.amazonaws.com".to_string(),
            ),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), "20130524T000000Z".to_string()),
            (
                "x-amz-storage-class".to_string(),
                "REDUCED_REDUNDANCY".to_string(),
            ),
        ];
        let auth = sign_v4(
            "PUT",
            &uri,
            "",
            &headers,
            &payload_hash,
            "20130524T000000Z",
            "us-east-1",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        );
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, \
             Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"
        );
    }

    #[test]
    fn amz_date_formats_utc() {
        // 2026-11-21T12:34:56Z
        assert_eq!(
            amz_date(1_795_262_400_000 + 34 * 60_000 + 56_000),
            "20261121T123456Z"
        );
    }

    fn rec(key: u64, def: &str, start_ms: u64) -> String {
        serde_json::json!({
            "format": 1,
            "instanceKey": key,
            "tables": {"process_instances": [{"key": key, "process_definition_id": def, "start_date_ms": start_ms}]}
        })
        .to_string()
    }

    #[test]
    fn partitions_by_start_date_and_definition() {
        let day1 = 1_795_262_400_000; // 2026-11-21
        let day2 = day1 + 86_400_000;
        let lines = vec![
            rec(1, "order", day1),
            rec(2, "invoice", day1),
            rec(3, "order", day1 + 1000),
            rec(4, "order", day2),
            "{\"format\":1,\"instanceKey\":5}".to_string(),
            rec(6, "a/b=c", day1),
        ];
        let objs = partition_batch(&lines, "pre", 2, day2 + 5);
        let keys: Vec<String> = objs
            .iter()
            .map(|o| {
                let (dir, leaf) = o.key.rsplit_once('/').unwrap();
                assert!(
                    leaf.starts_with("p2-") && leaf.ends_with(".ndjson.zst"),
                    "{leaf}"
                );
                assert_eq!(leaf.len(), "p2-".len() + 32 + ".ndjson.zst".len());
                dir.to_string()
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                "pre/date=2026-11-21/processDefinitionId=a%2Fb%3Dc",
                "pre/date=2026-11-21/processDefinitionId=invoice",
                "pre/date=2026-11-21/processDefinitionId=order",
                "pre/date=2026-11-22/processDefinitionId=__HIVE_DEFAULT_PARTITION__",
                "pre/date=2026-11-22/processDefinitionId=order",
            ]
        );
        assert_eq!(objs[2].lines, vec![&lines[0], &lines[2]]);
        // Every line lands in exactly one object.
        assert_eq!(
            objs.iter().map(|o| o.lines.len()).sum::<usize>(),
            lines.len()
        );
    }

    /// Distinct ids never share a directory (the lossy-sanitiser class).
    #[test]
    fn definition_segments_are_collision_free() {
        let ids = [
            "ord\u{e9}r",
            "ord_r",
            "caf\u{e9}",
            "caf_",
            "a/b",
            "a_b",
            "a=b",
            "a%2Fb",
            ".",
            "..",
            "_",
            "x.y",
            "x_y",
            DEFAULT_PARTITION,
        ];
        let mut seen = std::collections::BTreeSet::new();
        for id in ids {
            let seg = encode_segment(Some(id));
            assert!(
                seg.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'%')),
                "{seg}"
            );
            assert!(seen.insert(seg.clone()), "collision on {id} -> {seg}");
        }
        assert!(seen.insert(encode_segment(None)), "missing id collides");
        assert_eq!(encode_segment(Some("")), encode_segment(None));
        assert_eq!(encode_segment(Some("ord\u{e9}r")), "ord%C3%A9r");
        assert_eq!(encode_segment(Some("ord_r")), "ord_r");
    }

    #[test]
    fn keys_are_content_addressed() {
        // Independent writers (same prefix + partition, same millisecond) with
        // different batches must never share a key; identical content must.
        let a = vec![rec(1, "order", 0)];
        let b = vec![rec(2, "order", 0)];
        let ka = &partition_batch(&a, "pre", 0, 5)[0].key;
        let kb = &partition_batch(&b, "pre", 0, 5)[0].key;
        assert_ne!(ka, kb);
        assert_eq!(ka, &partition_batch(&a, "pre", 0, 999)[0].key);
    }

    #[test]
    fn signed_host_drops_default_ports() {
        for (url, host) in [
            (
                "https://s3.us-east-1.amazonaws.com:443/b/k",
                "s3.us-east-1.amazonaws.com",
            ),
            ("http://minio:80/b/k", "minio"),
            ("http://minio:9000/b/k", "minio:9000"),
            ("https://h:8443/k", "h:8443"),
            ("https://bkt.h/k", "bkt.h"),
        ] {
            assert_eq!(signed_host(url).unwrap(), host, "{url}");
        }
        assert!(signed_host("not a url").is_err());
    }

    #[test]
    fn re_offered_batch_skips_already_acknowledged_objects() {
        // First object acked, second rejected; the re-offered batch (later
        // clock) must PUT only the missing object.
        let (ep, seen) = mock_s3(vec![200, 403]);
        let mut a = archive(&ep);
        let lines = vec![rec(1, "a", 0), rec(2, "b", 0)];
        assert!(a.append(&lines, 0).is_err());
        a.append(&lines, 60_000).unwrap();
        let seen = seen.lock().unwrap();
        let puts: Vec<&Captured> = seen.iter().filter(|r| r.0 == "PUT").collect();
        assert_eq!(puts.len(), 3);
        assert_eq!(puts[1].1, puts[2].1);
        assert_ne!(puts[0].1, puts[2].1);
    }

    #[test]
    fn encoded_object_round_trips_through_zstd() {
        let lines = [rec(1, "x", 0), rec(2, "x", 0)];
        let refs: Vec<&String> = lines.iter().collect();
        let raw = zstd::decode_all(&encode_object(&refs).unwrap()[..]).unwrap();
        assert_eq!(
            String::from_utf8(raw).unwrap(),
            format!("{}\n{}\n", lines[0], lines[1])
        );
    }

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(backoff(1), BASE_BACKOFF);
        assert_eq!(backoff(2), BASE_BACKOFF * 2);
        assert_eq!(backoff(3), BASE_BACKOFF * 4);
        assert_eq!(backoff(40), MAX_BACKOFF);
    }

    #[test]
    fn status_classification() {
        assert_eq!(classify_status(200), Attempt::Ok);
        assert!(matches!(classify_status(503), Attempt::Retryable(_)));
        assert!(matches!(classify_status(429), Attempt::Retryable(_)));
        assert!(matches!(classify_status(403), Attempt::Fatal(_)));
        assert!(matches!(classify_status(404), Attempt::Fatal(_)));
    }

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn config_absent_without_bucket() {
        assert_eq!(S3Config::from_lookup(env(&[])), Ok(None));
        assert_eq!(S3Config::from_lookup(env(&[(ENV_BUCKET, "  ")])), Ok(None));
    }

    #[test]
    fn config_requires_credentials_once_bucket_is_set() {
        assert!(S3Config::from_lookup(env(&[(ENV_BUCKET, "b")])).is_err());
        assert!(
            S3Config::from_lookup(env(&[(ENV_BUCKET, "b"), (ENV_ACCESS_KEY_ID, "k")])).is_err()
        );
    }

    #[test]
    fn config_defaults_and_aws_fallbacks() {
        let c = S3Config::from_lookup(env(&[
            (ENV_BUCKET, "b"),
            ("AWS_ACCESS_KEY_ID", "k"),
            ("AWS_SECRET_ACCESS_KEY", "s"),
            ("AWS_REGION", "eu-west-1"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(c.endpoint, "https://s3.eu-west-1.amazonaws.com");
        assert_eq!(c.region, "eu-west-1");
        assert_eq!(c.prefix, DEFAULT_PREFIX);
        assert!(c.path_style);
        assert_eq!(c.max_attempts, DEFAULT_MAX_ATTEMPTS);
    }

    #[test]
    fn config_rejects_bad_values() {
        let base = [
            (ENV_BUCKET, "b"),
            (ENV_ACCESS_KEY_ID, "k"),
            (ENV_SECRET_ACCESS_KEY, "s"),
        ];
        let with = |extra: (&'static str, &'static str)| {
            let mut v = base.to_vec();
            v.push(extra);
            S3Config::from_lookup(env(&v))
        };
        assert!(with((ENV_PATH_STYLE, "maybe")).is_err());
        assert!(with((ENV_MAX_ATTEMPTS, "0")).is_err());
        assert!(with((ENV_ENDPOINT, "minio:9000")).is_err());
        let c = with((ENV_PATH_STYLE, "false")).unwrap().unwrap();
        assert!(!c.path_style);
    }

    #[test]
    fn debug_never_prints_secrets() {
        let c = S3Config::from_lookup(env(&[
            (ENV_BUCKET, "b"),
            (ENV_ACCESS_KEY_ID, "AKIDSECRETISH"),
            (ENV_SECRET_ACCESS_KEY, "topsecretvalue"),
            (ENV_SESSION_TOKEN, "tokenvalue"),
        ]))
        .unwrap()
        .unwrap();
        let d = format!("{c:?} {c}");
        assert!(
            !d.contains("topsecretvalue")
                && !d.contains("tokenvalue")
                && !d.contains("AKIDSECRETISH")
        );
    }

    #[test]
    fn locate_path_and_virtual_host_style() {
        let mut c = S3Config::from_lookup(env(&[
            (ENV_BUCKET, "bkt"),
            (ENV_ENDPOINT, "http://minio:9000/"),
            (ENV_ACCESS_KEY_ID, "k"),
            (ENV_SECRET_ACCESS_KEY, "s"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(
            c.locate("p/date=2026-01-01/x.zst"),
            (
                "http://minio:9000/bkt/p/date%3D2026-01-01/x.zst".to_string(),
                "minio:9000".to_string(),
                "/bkt/p/date%3D2026-01-01/x.zst".to_string()
            )
        );
        c.path_style = false;
        assert_eq!(
            c.locate("k.zst"),
            (
                "http://bkt.minio:9000/k.zst".to_string(),
                "bkt.minio:9000".to_string(),
                "/k.zst".to_string()
            )
        );
    }

    /// One captured request: (method, path, headers, body).
    type Captured = (String, String, Vec<(String, String)>, Vec<u8>);

    /// A tiny in-memory S3: each `PUT` is answered with the next status in
    /// `statuses` (then 200) and, on a 2xx, stored; a `GET` serves the stored
    /// object (with the `PUT`'s `ETag`) or 404. Captures every request.
    fn mock_s3(statuses: Vec<u16>) -> (String, Arc<Mutex<Vec<Captured>>>) {
        mock_s3_with(statuses, |b| b)
    }

    /// [`mock_s3`] whose `GET` serves `read(stored)` instead of the stored
    /// bytes, to model a store that does not hand back what it acknowledged.
    fn mock_s3_with(
        statuses: Vec<u16>,
        read: fn(Vec<u8>) -> Vec<u8>,
    ) -> (String, Arc<Mutex<Vec<Captured>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen2 = Arc::clone(&seen);
        std::thread::spawn(move || {
            let mut statuses = statuses.into_iter();
            let mut objects: BTreeMap<String, Vec<u8>> = BTreeMap::new();
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap_or(0) == 0 {
                    continue;
                }
                let mut parts = line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_string();
                let path = parts.next().unwrap_or_default().to_string();
                let mut headers = Vec::new();
                let mut len = 0usize;
                loop {
                    let mut h = String::new();
                    reader.read_line(&mut h).unwrap();
                    let h = h.trim_end();
                    if h.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = h.split_once(':') {
                        let (k, v) = (k.trim().to_ascii_lowercase(), v.trim().to_string());
                        if k == "content-length" {
                            len = v.parse().unwrap();
                        }
                        headers.push((k, v));
                    }
                }
                let mut body = vec![0; len];
                reader.read_exact(&mut body).unwrap();
                let (status, out) = if method == "PUT" {
                    let status = statuses.next().unwrap_or(200);
                    if (200..300).contains(&status) {
                        objects.insert(path.clone(), body.clone());
                    }
                    (status, Vec::new())
                } else {
                    match objects.get(&path) {
                        Some(b) => (200, read(b.clone())),
                        None => (404, Vec::new()),
                    }
                };
                seen2.lock().unwrap().push((method, path, headers, body));
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status} X\r\netag: \"e1\"\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    out.len()
                );
                let _ = stream.write_all(&out);
            }
        });
        (format!("http://{addr}"), seen)
    }

    fn archive(endpoint: &str) -> S3Archive {
        let cfg = S3Config::from_lookup(env(&[
            (ENV_BUCKET, "bkt"),
            (ENV_ACCESS_KEY_ID, "AKID"),
            (ENV_SECRET_ACCESS_KEY, "SECRET"),
            (ENV_SESSION_TOKEN, "TOKEN"),
            (ENV_MAX_ATTEMPTS, "3"),
        ]))
        .unwrap()
        .unwrap();
        let mut a = S3Archive::new(
            S3Config {
                endpoint: endpoint.to_string(),
                ..cfg
            },
            4,
            Duration::from_secs(5),
        )
        .unwrap();
        a.sleep = |_| {};
        a
    }

    #[test]
    fn append_puts_one_signed_zstd_object_per_partition() {
        let (ep, seen) = mock_s3(vec![]);
        let mut a = archive(&ep);
        let day = 1_795_262_400_000;
        let lines = vec![
            rec(1, "order", day),
            rec(2, "invoice", day),
            rec(3, "order", day),
        ];
        a.append(&lines, day).unwrap();
        let seen = seen.lock().unwrap();
        // Each object is PUT, then read back before it counts as acknowledged.
        let methods: Vec<&str> = seen.iter().map(|r| r.0.as_str()).collect();
        assert_eq!(methods, ["PUT", "GET", "PUT", "GET"]);
        let mut all = String::new();
        for (method, path, headers, body) in seen.iter() {
            let h = |k: &str| headers.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
            if method == "GET" {
                assert!(
                    h("authorization")
                        .unwrap()
                        .starts_with("AWS4-HMAC-SHA256 Credential=AKID/")
                );
                continue;
            }
            assert!(
                path.starts_with("/bkt/nanobpm-history/date%3D2026-11-21/processDefinitionId%3D"),
                "{path}"
            );
            assert!(
                h("authorization")
                    .unwrap()
                    .starts_with("AWS4-HMAC-SHA256 Credential=AKID/")
            );
            assert_eq!(h("x-amz-security-token").as_deref(), Some("TOKEN"));
            assert_eq!(
                h("x-amz-content-sha256").unwrap(),
                hex(&Sha256::digest(body))
            );
            all.push_str(&String::from_utf8(zstd::decode_all(&body[..]).unwrap()).unwrap());
        }
        for l in &lines {
            assert!(all.contains(l.as_str()));
        }
    }

    #[test]
    fn transient_failures_are_retried_with_the_same_key() {
        let before = crate::metrics::history_archive_retries_total();
        let (ep, seen) = mock_s3(vec![503, 500]);
        let mut a = archive(&ep);
        a.append(&[rec(1, "order", 0)], 0).unwrap();
        let seen = seen.lock().unwrap();
        let puts = seen.iter().filter(|r| r.0 == "PUT").count();
        assert_eq!(puts, 3);
        assert!(seen.iter().all(|r| r.1 == seen[0].1));
        assert!(crate::metrics::history_archive_retries_total() >= before + 2);
    }

    #[test]
    fn exhausted_retries_fail_the_batch() {
        let (ep, seen) = mock_s3(vec![503, 503, 503]);
        let mut a = archive(&ep);
        assert!(a.append(&[rec(1, "order", 0)], 0).is_err());
        assert_eq!(seen.lock().unwrap().len(), 3);
    }

    #[test]
    fn non_retryable_status_fails_without_retry() {
        let (ep, seen) = mock_s3(vec![403]);
        let mut a = archive(&ep);
        let err = a.append(&[rec(1, "order", 0)], 0).unwrap_err();
        assert!(err.to_string().contains("403"));
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_failed_object_fails_the_whole_batch() {
        // First object acked, second rejected: the batch must not be acknowledged.
        let (ep, _seen) = mock_s3(vec![200, 403]);
        let mut a = archive(&ep);
        let lines = vec![rec(1, "a", 0), rec(2, "b", 0)];
        assert!(a.append(&lines, 0).is_err());
    }

    /// A store that 2xx's the PUT but serves different bytes back must not
    /// acknowledge the batch (the eviction it would authorise is irreversible).
    #[test]
    fn readback_mismatch_is_never_acknowledged() {
        let (ep, seen) = mock_s3_with(vec![], |mut b| {
            if let Some(x) = b.first_mut() {
                *x ^= 0xff;
            }
            b
        });
        let mut a = archive(&ep);
        let err = a.append(&[rec(1, "order", 0)], 0).unwrap_err();
        assert!(
            err.to_string().contains("read-back content mismatch"),
            "{err}"
        );
        // Retried (same key) up to max_attempts, each PUT followed by a GET.
        let seen = seen.lock().unwrap();
        assert_eq!(seen.iter().filter(|r| r.0 == "PUT").count(), 3);
        assert_eq!(seen.iter().filter(|r| r.0 == "GET").count(), 3);
        assert!(a.acked.is_empty());
    }

    fn resp(status: u16, etag: Option<&str>, body: &[u8]) -> Response {
        Response {
            status,
            etag: etag.map(str::to_string),
            body: body.to_vec(),
        }
    }

    #[test]
    fn readback_verification_rules() {
        let sent = hex(&Sha256::digest(b"abc"));
        assert_eq!(
            verify_readback(&sent, Some("\"x\""), &resp(200, Some("\"x\""), b"abc")),
            Attempt::Ok
        );
        // No ETag on either side: the content hash alone decides.
        assert_eq!(
            verify_readback(&sent, None, &resp(200, None, b"abc")),
            Attempt::Ok
        );
        assert_eq!(
            verify_readback(&sent, Some("\"x\""), &resp(200, None, b"abc")),
            Attempt::Ok
        );
        assert!(matches!(
            verify_readback(&sent, Some("\"x\""), &resp(200, Some("\"y\""), b"abc")),
            Attempt::Retryable(e) if e.contains("ETag mismatch")
        ));
        assert!(matches!(
            verify_readback(&sent, None, &resp(200, None, b"abd")),
            Attempt::Retryable(e) if e.contains("content mismatch")
        ));
        assert!(matches!(
            verify_readback(&sent, None, &resp(200, None, b"")),
            Attempt::Retryable(_)
        ));
        assert!(matches!(
            verify_readback(&sent, None, &resp(404, None, b"")),
            Attempt::Retryable(_)
        ));
        assert!(matches!(
            verify_readback(&sent, None, &resp(503, None, b"")),
            Attempt::Retryable(_)
        ));
        assert!(matches!(
            verify_readback(&sent, None, &resp(403, None, b"abc")),
            Attempt::Fatal(_)
        ));
    }

    #[test]
    fn unreachable_endpoint_fails() {
        // Bind then drop to get a closed port.
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut a = archive(&format!("http://127.0.0.1:{port}"));
        assert!(a.append(&[rec(1, "a", 0)], 0).is_err());
    }

    fn cfg_with(extra: &[(&str, &str)]) -> Result<Option<S3Config>, String> {
        let mut m: std::collections::BTreeMap<String, String> = [
            (ENV_BUCKET, "b"),
            (ENV_ACCESS_KEY_ID, "AK"),
            (ENV_SECRET_ACCESS_KEY, "SK"),
        ]
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
        for (k, v) in extra {
            m.insert((*k).to_string(), (*v).to_string());
        }
        S3Config::from_lookup(|k| m.get(k).cloned())
    }

    #[test]
    fn rejects_dot_segment_prefix_endpoint_and_bucket() {
        for p in ["reports/../history", "./x", "a/%2E%2e/b", "a/.%2e", ".."] {
            assert!(cfg_with(&[(ENV_PREFIX, p)]).is_err(), "prefix {p}");
        }
        for e in [
            "http://h/a/../b",
            "http://h/./b",
            "http://h/%2e%2E",
            "http://h/a\\..\\b",
            "http://h/a\\b",
            "http://h/a b",
            "http://h/%41",
            "http://h/a%2Fb",
            "http://h/a%20b",
        ] {
            assert!(cfg_with(&[(ENV_ENDPOINT, e)]).is_err(), "endpoint {e}");
        }
        for b in ["..", ".", "a/b"] {
            assert!(cfg_with(&[(ENV_BUCKET, b)]).is_err(), "bucket {b}");
        }
        assert!(cfg_with(&[(ENV_PREFIX, "a..b/c.d")]).is_ok());
        assert!(cfg_with(&[(ENV_ENDPOINT, "http://h/base.v1")]).is_ok());
    }

    #[test]
    fn rejects_credential_bearing_endpoints() {
        for e in [
            "https://user:pw@h",
            "https://user@h",
            "https://h/?token=secret",
            "https://h/#frag",
        ] {
            assert!(cfg_with(&[(ENV_ENDPOINT, e)]).is_err(), "endpoint {e}");
        }
    }

    #[test]
    fn display_and_debug_redact_endpoint_credentials() {
        let mut c = cfg_with(&[]).unwrap().unwrap();
        // Constructed directly (bypassing validation) to pin the formatters.
        c.endpoint = "https://user:hunter2@h/p?token=qsecret#f".to_string();
        for out in [format!("{c}"), format!("{c:?}")] {
            assert!(!out.contains("hunter2"), "{out}");
            assert!(!out.contains("qsecret"), "{out}");
            assert!(!out.contains("user"), "{out}");
        }
    }
}
