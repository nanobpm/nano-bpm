//! Out-of-process delegation to the `@nanobpm/urban` CLI (`urban`).
//!
//! Per ADRs 0052/0053/0054 (epic #514, "dry out the Nano host") the console is
//! migrating from its embedded Rust + TS codegen to spawning the shared
//! `@nanobpm/urban` toolkit out-of-process (`urban gen` / `urban run`): the
//! manifest is the contract and `@nanobpm/urban` is the one interpreter +
//! deriver, so hosts (CLI, IDE, console) are interchangeable front-ends over
//! the same library rather than parallel re-implementations of it.
//!
//! This module is the **single host-side seam** for locating and probing that
//! binary. Keeping resolution in one place is what lets the later delegation
//! steps (spawn `urban gen`, delete the embedded codegen) rewire call sites
//! without each one growing its own copy of the lookup.
//!
//! ## Coordination seam — issue #520
//!
//! [`find_urban`] is the one place the console resolves the `urban` binary
//! (ownership agreed on #522: #522 owns the single resolver + the
//! `urbanAvailable` status field; #520 injects the pack lookup here and consumes
//! `urbanAvailable` in the frontend). Issue #520 delivers `urban` as a
//! first-party marketplace App pack (`nano-ide-app-urban`), lazy-installed under
//! `<workspace>/extensions/<pkg>/node_modules/.bin/urban`. That pack-relative
//! lookup plugs in **here**, at the marked `#520 seam`, between the
//! explicit-env override and the `PATH` probe — making the resolution order
//! `NANOBPMN_URBAN_BIN` → pack → `PATH` (today, before that seam is filled, it
//! is simply `NANOBPMN_URBAN_BIN` → `PATH`). Do not add a second resolver
//! elsewhere — extend this one.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// Name of the `urban` executable, platform-adjusted (npm installs a `.cmd`
/// shim on Windows).
const URBAN_EXE: &str = if cfg!(windows) { "urban.cmd" } else { "urban" };

/// The pack-relative `urban` binary path: `<extensions>/nanobpm__nano-ide-app-urban/
/// node_modules/.bin/urban`. This is the Studio-managed acquisition path — the
/// pack is lazy-installed on first Urban use (#520) — and is preferred over an
/// ambient `PATH` install so a Studio-pinned `urban` wins. Returns the
/// candidate path unconditionally (existence is checked by [`resolve_urban`]).
///
/// The pack directory is resolved through [`super::extensions::pack_install_dir`]
/// from the canonical [`super::extensions::URBAN_PACK_PKG`] name, so the install
/// target (the installer) and the lookup target (here) are guaranteed to be the
/// same path — one spelling, no drift. Falls back to the bare extensions root if
/// the pack name ever fails validation (it will not: it is a compile-time const).
fn pack_urban_bin() -> PathBuf {
    super::extensions::pack_install_dir(super::extensions::URBAN_PACK_PKG)
        .unwrap_or_else(super::extensions::extensions_root)
        .join("node_modules")
        .join(".bin")
        .join(URBAN_EXE)
}

/// The project-local `urban` binary path: `<project>/node_modules/.bin/urban`.
/// This is the toolkit an Urban app declares in its own `package.json` and that
/// a plain `npm install` (or the console's post-apply refresh) materialises —
/// the exact version the app was authored/tested against. Returns the candidate
/// path unconditionally (existence is checked by [`resolve_urban`]).
///
/// The nano server process's own `PATH` does not include a project's local
/// `node_modules/.bin` (only an npm script's environment does), so without an
/// explicit probe here a project-local install is invisible to the host — the
/// bug behind #776.
fn project_urban_bin(project_dir: &Path) -> PathBuf {
    project_dir
        .join("node_modules")
        .join(".bin")
        .join(URBAN_EXE)
}

/// Locates the `urban` CLI binary, mirroring [`super::workers::find_node`].
/// The resolution order is `NANOBPMN_URBAN_BIN` (explicit override) → the
/// first-party marketplace pack ([`pack_urban_bin`]) → `PATH`.
///
/// This is the **host-global** lookup, used for the `urbanAvailable` capability
/// flag and pack-install decisions. Project-scoped call sites (`urban gen` /
/// `urban derive` for a specific app) should prefer [`find_urban_for`], which
/// also consults the project's own `node_modules/.bin/urban`.
///
/// Returns `None` when no binary is found; callers then report
/// `urbanAvailable: false` so the Studio can prompt the user to install the
/// pack. The order is deliberate (agreed on #520/#522): an explicit override
/// always wins, the first-party pack is preferred over an ambient `PATH`
/// install so a Studio-pinned `urban` wins, and there is no `npx` fallback —
/// the pack is the real-machine acquisition path.
///
/// The actual matching is delegated to the pure [`resolve_urban`] so it can be
/// unit-tested without mutating the global process environment (which is UB
/// under parallel `cargo test`).
pub(crate) fn find_urban() -> Option<PathBuf> {
    let bin_override = std::env::var("NANOBPMN_URBAN_BIN").ok();
    let pack = pack_urban_bin();
    let path = std::env::var_os("PATH");
    resolve_urban(
        bin_override.as_deref(),
        Some(pack.as_path()),
        None,
        path.as_deref(),
    )
}

/// Project-scoped variant of [`find_urban`] that also consults the project's own
/// `<project_dir>/node_modules/.bin/urban`, ranked between the marketplace pack
/// and `PATH`. Resolution order:
///
///   `NANOBPMN_URBAN_BIN` → marketplace pack → `<project>/node_modules/.bin/urban` → `PATH`
///
/// The project-local install (the version the app declares in its `package.json`
/// and that its post-apply refresh `npm install`s) wins over a bare ambient
/// `PATH` install — "run the version the app was authored/tested against" — but
/// still yields to an explicit override and the Studio-pinned pack, preserving
/// existing precedence (#776).
pub(crate) fn find_urban_for(project_dir: &Path) -> Option<PathBuf> {
    let bin_override = std::env::var("NANOBPMN_URBAN_BIN").ok();
    let pack = pack_urban_bin();
    let local = project_urban_bin(project_dir);
    let path = std::env::var_os("PATH");
    resolve_urban(
        bin_override.as_deref(),
        Some(pack.as_path()),
        Some(local.as_path()),
        path.as_deref(),
    )
}

/// Pure core of [`find_urban`] / [`find_urban_for`]: given the
/// `NANOBPMN_URBAN_BIN` override, the marketplace-pack bin candidate, the
/// optional project-local bin candidate, and the `PATH` value, applies the
/// `env → pack → project-local → PATH` resolution. Kept free of any global-env
/// reads so it is deterministic and testable in parallel.
fn resolve_urban(
    bin_override: Option<&str>,
    pack_bin: Option<&Path>,
    local_bin: Option<&Path>,
    path: Option<&OsStr>,
) -> Option<PathBuf> {
    if let Some(p) = bin_override
        && !p.is_empty()
    {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Some(pb);
        }
    }
    // #520 seam: the marketplace pack's `<pack>/node_modules/.bin/urban`, tried
    // before the project-local install and `PATH` so a Studio-pinned pack wins.
    if let Some(pack) = pack_bin
        && pack.is_file()
    {
        return Some(pack.to_path_buf());
    }
    // #776: the project's own `<project>/node_modules/.bin/urban` — the version
    // the app declares — preferred over a bare ambient `PATH` install. Absent
    // for host-global lookups ([`find_urban`]), present for project-scoped ones.
    if let Some(local) = local_bin
        && local.is_file()
    {
        return Some(local.to_path_buf());
    }
    if let Some(path) = path {
        for dir in std::env::split_paths(path) {
            let cand = dir.join(URBAN_EXE);
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

/// Whether the `urban` CLI is available on this host — surfaced as
/// `urbanAvailable` next to `nodeAvailable` in the project status JSON so the
/// Studio can gate urban-app affordances (mirrors
/// [`super::workers::WorkerSupervisor::node_available`]). Presence only; the
/// binary is not executed. Host-global (override/pack/`PATH`); a project-local
/// install is not counted here — see [`urban_available_for`].
pub(crate) fn urban_available() -> bool {
    find_urban().is_some()
}

/// Project-scoped counterpart of [`urban_available`]: whether an `urban` binary
/// resolves for `project_dir`, including the project's own
/// `node_modules/.bin/urban` (#776). Used to gate project codegen delegation so
/// an app whose toolkit lives only in its local `node_modules` still gens.
pub(crate) fn urban_available_for(project_dir: &Path) -> bool {
    find_urban_for(project_dir).is_some()
}

/// Whether a resolved `urban` binary supports **model derivation** — the
/// `urban derive [--stdout]` subcommand + the `urban gen --no-models` flag
/// (nano-ide#92, ADR 0045/0048). This is a **capability probe, not a version
/// check** (agreed on #522): probing `urban --help` survives forks, backports
/// and out-of-band installs, and keeps correctness console-owned rather than
/// coupled to parsing `urbanVersion` (#529, kept for telemetry only).
///
/// The delegation call sites (`derive_models`/`generate_models` →
/// `urban derive --stdout`; `regenerate_domain_types` → `urban gen --no-models`)
/// gate on this so an older toolkit that predates derivation falls back to the
/// console's embedded driver / bare `urban gen` — additive + non-regressing,
/// exactly like #530. Derived from the memoised, single-flight
/// [`urban_help_text`] read, so we never re-spawn the binary per capability we
/// gate on or across concurrent cold-cache callers.
pub(crate) async fn urban_supports_derive(urban: &Path) -> bool {
    urban_help_text(urban)
        .await
        .as_deref()
        .map(help_indicates_derive)
        .unwrap_or(false)
}

/// Whether a resolved `urban` binary carries the **`urban data` op gateway** —
/// the ADR-0053 shared datasource seam (#522 slice b). A **capability probe, not
/// a version check** (same rationale as [`urban_supports_derive`]): probing
/// `urban --help` survives forks, backports and out-of-band installs.
///
/// The `run_data_op` seam gates on this so an Urban app whose resolved toolkit
/// predates the `data` op falls back to the console's embedded `data-cli.ts`
/// instead of failing — additive + non-regressing, exactly like the derive gate.
/// Without it, an older `urban` found via `PATH`/project-local install would be
/// routed to `urban data`, fail, and never reach the still-working embedded
/// fallback. Derived from the memoised [`urban_help_text`] read.
pub(crate) async fn urban_supports_data(urban: &Path) -> bool {
    urban_help_text(urban)
        .await
        .as_deref()
        .map(help_indicates_data)
        .unwrap_or(false)
}

/// Identity of a resolved toolkit install: the binary path, its resolved
/// target, its size/mtime, and — because `urban` is a thin bootstrap for
/// `dist/cli.js` — the enclosing npm package's `package.json` bytes (its
/// version) plus its `dist/cli.js` size/mtime. An implementation update that
/// leaves the launcher untouched still changes this value (#1836). It is the
/// single source of truth for "did the toolkit change": the capability cache
/// and the serve-worker fingerprint both key on it.
pub(crate) fn toolkit_identity(urban: &Path) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    urban.hash(&mut h);
    let stamp = |p: &Path, h: &mut std::collections::hash_map::DefaultHasher| {
        if let Ok(md) = std::fs::metadata(p) {
            md.len().hash(h);
            md.modified().ok().hash(h);
        } else {
            0u8.hash(h);
        }
    };
    stamp(urban, &mut h);
    if let Ok(real) = std::fs::canonicalize(urban) {
        real.hash(&mut h);
        if let Some(dir) = toolkit_package_dir(&real) {
            if let Ok(bytes) = std::fs::read(dir.join("package.json")) {
                bytes.hash(&mut h);
            }
            stamp(&dir.join("dist").join("cli.js"), &mut h);
        }
    }
    h.finish()
}

/// The npm package directory of the `@nanobpm/urban` install a resolved
/// launcher runs. npm shims (Windows `.cmd`/`.ps1`/extensionless shell shims,
/// which are regular files rather than symlinks) do not live inside the
/// package, so their layouts are resolved first: a project-local
/// `node_modules/.bin/urban*` → `node_modules/@nanobpm/urban`, and a global
/// `<prefix>/urban*` → `<prefix>/node_modules/@nanobpm/urban` (#1836). Only
/// otherwise (a symlink resolved into the package) does the nearest enclosing
/// `package.json` win — never an unrelated app/pack manifest above a shim.
pub(crate) fn toolkit_package_dir(real: &Path) -> Option<std::path::PathBuf> {
    let bin_dir = real.parent()?;
    if let Some(dir) = npm_shim_targets(real)
        .into_iter()
        .find(|d| d.join("package.json").is_file())
    {
        return Some(dir);
    }
    if bin_dir.file_name().is_some_and(|n| n == ".bin") {
        // A shim whose package is missing: never attribute an enclosing
        // project's manifest to the toolkit.
        return None;
    }
    // Nearest enclosing package (bin/ sits at most a few levels deep).
    real.ancestors()
        .skip(1)
        .take(4)
        .find(|d| d.join("package.json").is_file())
        .map(Path::to_path_buf)
}

/// The `@nanobpm/urban` package directories an npm shim at `launcher` would
/// run: `node_modules/.bin/urban*` → `node_modules/@nanobpm/urban`, and a
/// global `<prefix>/urban*` → `<prefix>/node_modules/@nanobpm/urban`.
fn npm_shim_targets(launcher: &Path) -> Vec<std::path::PathBuf> {
    let Some(bin_dir) = launcher.parent() else {
        return Vec::new();
    };
    let mut shim_targets = Vec::new();
    if bin_dir.file_name().is_some_and(|n| n == ".bin")
        && let Some(nm) = bin_dir.parent()
    {
        shim_targets.push(nm.join("@nanobpm").join("urban"));
    }
    shim_targets.push(bin_dir.join("node_modules").join("@nanobpm").join("urban"));
    shim_targets
}

/// Whether the resolved toolkit's `urban data` gateway has the long-lived
/// `--serve` mode (#1836). The version floor is [`urban_meets_data_min_version`]. A `data`-capable toolkit
/// without it is rejected with an upgrade instruction (no fallback).
pub(crate) async fn urban_supports_data_serve(urban: &Path) -> bool {
    urban_help_text(urban)
        .await
        .as_deref()
        .map(help_indicates_data_serve)
        .unwrap_or(false)
}

/// The `urban --help` text for a resolved binary (stdout + stderr concatenated,
/// `NO_COLOR`), memoised per binary path. This is the **single** place a toolkit
/// is spawned to probe its capabilities: every `urban_supports_*` gate derives
/// its answer from this one cached read via a pure `help_indicates_*` predicate,
/// so a given binary's help is read once and shared across every capability gate
/// — one cached read, no per-capability cache to drift out of sync.
///
/// Probes are **single-flight per binary path** (`PROBES` lock map): concurrent
/// cold-cache callers for the same path serialize on its per-path lock and
/// re-check the cache after acquiring it, so at most one `urban --help`
/// subprocess runs for a given binary at a time and every waiting caller shares
/// the cached result. Every call after the cache is warm reuses the stored text
/// without spawning. The help is stored as an `Arc<str>` so a warm hit is a
/// cheap refcount bump rather than a full copy of the (potentially large) help
/// output, even when `run_data_op` gates on it per Data-panel op. The entry is
/// keyed on the binary path and stamped with [`toolkit_identity`]; a warm hit
/// re-stats the toolkit (a few `metadata` calls, no spawn) and re-probes when
/// the identity changed, so an in-place upgrade or downgrade at the same path
/// (an `npm install` bumping `node_modules/.bin/urban`, a pack reinstall) is
/// picked up immediately — the `--serve` gate can neither keep rejecting
/// a toolkit after an upgrade nor keep passing `--serve` to a downgraded
/// toolkit (#1836). `None`
/// means the binary could not be run **or** `urban --help` exited non-zero: we
/// only accept and cache help text on a successful exit, so a binary that errors
/// out (or whose error message happens to contain a capability marker) cannot
/// false-positive the gate into routing to a broken `urban <op>` — it falls back
/// to the embedded path exactly like an absent binary.
///
/// A **timed-out** probe is cached too, but only for a short TTL
/// ([`help_pipe_timeout`]): a hung `urban --help` must not let a cold-cache
/// burst of N callers each serialize on the single-flight lock and re-run the
/// full probe, piling up roughly N × timeout of delay outside gateway admission.
/// Sharing the timeout outcome lets every caller already waiting on the probe
/// lock return `None` immediately, while a caller arriving *after* the TTL
/// re-probes so a recovered binary is not blacklisted for the process lifetime.
async fn urban_help_text(urban: &Path) -> Option<std::sync::Arc<str>> {
    use std::sync::{Arc, Mutex, OnceLock};
    use std::time::Instant;

    /// Cached outcome of probing one binary's `urban --help`. `Ready` is the
    /// permanent result (`Some` = help text, `None` = could not run / non-zero
    /// exit) and lives for the process lifetime. `TimedOut` is a *negative*
    /// entry with a TTL: it shares one probe's timeout with every concurrent
    /// caller, then expires so a later request retries.
    enum HelpCacheEntry {
        /// Keyed by [`toolkit_identity`] so an in-place upgrade/downgrade at
        /// the same path re-probes instead of serving stale capabilities.
        Ready(u64, Option<Arc<str>>),
        TimedOut(Instant),
    }

    static CACHE: OnceLock<Mutex<std::collections::HashMap<PathBuf, HelpCacheEntry>>> =
        OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(std::collections::HashMap::new()));
    // Recover from a poisoned mutex rather than propagating the panic: the lock
    // only guards a tiny insert/get (no user code runs under it), so a poisoned
    // guard carries a valid map — matching this module's poison-recovery pattern
    // keeps the capability gate robust instead of taking down urban delegation.
    //
    // A fresh `TimedOut` entry is a hit (return `None` without re-probing); an
    // expired one falls through to re-probe so a recovered binary can retry.
    let lookup = |cache: &Mutex<std::collections::HashMap<PathBuf, HelpCacheEntry>>| match cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(urban)
    {
        Some(HelpCacheEntry::Ready(id, help)) if *id == toolkit_identity(urban) => {
            Some(Ok(help.clone()))
        }
        Some(HelpCacheEntry::TimedOut(at)) if at.elapsed() < help_pipe_timeout() => Some(Err(())),
        _ => None,
    };
    match lookup(cache) {
        Some(Ok(help)) => return help,
        Some(Err(())) => return None,
        None => {}
    }
    // Single-flight the probe per binary (#1329): a cold-cache burst must not
    // spawn N concurrent `urban --help` processes ahead of the data-gateway
    // limiter's bounded admission. Probes of the same binary serialize on its
    // lock and re-check the cache, so at most one probe per binary is alive and
    // later callers read the result the first one cached. Distinct from the
    // gateway limiter, so a probe never consumes (or double-acquires) a slot.
    static PROBES: OnceLock<
        Mutex<std::collections::HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    > = OnceLock::new();
    let probe_lock = PROBES
        .get_or_init(|| Mutex::new(std::collections::HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(urban.to_path_buf())
        .or_default()
        .clone();
    let _probe = probe_lock.lock().await;
    match lookup(cache) {
        Some(Ok(help)) => return help,
        Some(Err(())) => return None,
        None => {}
    }
    let identity = toolkit_identity(urban);
    let entry = match urban_help_output(urban).await {
        UrbanHelpOutput::Success { stdout, stderr } => {
            let mut help = String::from_utf8_lossy(&stdout).into_owned();
            help.push_str(&String::from_utf8_lossy(&stderr));
            HelpCacheEntry::Ready(identity, Some(Arc::from(help)))
        }
        UrbanHelpOutput::NoHelp => HelpCacheEntry::Ready(identity, None),
        UrbanHelpOutput::TimedOut => HelpCacheEntry::TimedOut(Instant::now()),
    };
    cache
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(urban.to_path_buf(), entry);
    match lookup(cache) {
        Some(Ok(help)) => help,
        // We just inserted this entry, so a fresh `TimedOut` is the only other
        // reachable outcome; an expired one cannot occur within the same call.
        _ => None,
    }
}

enum UrbanHelpOutput {
    Success { stdout: Vec<u8>, stderr: Vec<u8> },
    NoHelp,
    TimedOut,
}

async fn urban_help_output(urban: &Path) -> UrbanHelpOutput {
    let program = absolute_urban_path(urban);
    let mut cmd = tokio::process::Command::new(&program);
    cmd.arg("--help")
        .env("NO_COLOR", "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(parent) = program.parent().filter(|p| !p.as_os_str().is_empty()) {
        cmd.current_dir(parent);
    }
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(_) => return UrbanHelpOutput::NoHelp,
    };
    let pid = child.id();
    let Some(stdout) = child.stdout.take() else {
        return UrbanHelpOutput::NoHelp;
    };
    let Some(stderr) = child.stderr.take() else {
        return UrbanHelpOutput::NoHelp;
    };
    let mut cleanup = UrbanProbeCleanup::new(pid);

    let probe = async {
        let (status, pipes) = tokio::join!(child.wait(), read_probe_pipes(stdout, stderr));
        (status, pipes)
    };
    tokio::pin!(probe);
    let mut killed_after_timeout = false;
    let (status, pipes) = tokio::select! {
        output = &mut probe => output,
        _ = tokio::time::sleep(help_pipe_timeout()) => {
            kill_urban_probe_group(pid);
            killed_after_timeout = true;
            match tokio::time::timeout(help_pipe_timeout(), &mut probe).await {
                Ok(output) => output,
                Err(_) => return UrbanHelpOutput::TimedOut,
            }
        }
    };
    let status = match status {
        Ok(status) => status,
        Err(_) if killed_after_timeout => return UrbanHelpOutput::TimedOut,
        Err(_) => return UrbanHelpOutput::NoHelp,
    };
    let (stdout, stderr) = match pipes {
        Ok(output) => output,
        Err(_) if killed_after_timeout => return UrbanHelpOutput::TimedOut,
        Err(_) => return UrbanHelpOutput::NoHelp,
    };
    cleanup.disarm();
    if status.success() {
        UrbanHelpOutput::Success { stdout, stderr }
    } else if killed_after_timeout {
        UrbanHelpOutput::TimedOut
    } else {
        UrbanHelpOutput::NoHelp
    }
}

struct UrbanProbeCleanup {
    pid: Option<u32>,
    armed: bool,
}

impl UrbanProbeCleanup {
    fn new(pid: Option<u32>) -> Self {
        Self { pid, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for UrbanProbeCleanup {
    fn drop(&mut self) {
        if self.armed {
            kill_urban_probe_group(self.pid);
        }
    }
}

async fn read_probe_pipes(
    mut stdout: tokio::process::ChildStdout,
    mut stderr: tokio::process::ChildStderr,
) -> std::io::Result<(Vec<u8>, Vec<u8>)> {
    use tokio::io::AsyncReadExt;

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    let (stdout_read, stderr_read) = tokio::join!(
        stdout.read_to_end(&mut stdout_buf),
        stderr.read_to_end(&mut stderr_buf)
    );
    stdout_read?;
    stderr_read?;
    Ok((stdout_buf, stderr_buf))
}

fn absolute_urban_path(urban: &Path) -> PathBuf {
    if urban.is_absolute() {
        return urban.to_path_buf();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(urban))
        .unwrap_or_else(|_| urban.to_path_buf())
}

fn help_pipe_timeout() -> std::time::Duration {
    if cfg!(test) {
        std::time::Duration::from_secs(5)
    } else {
        std::time::Duration::from_secs(10)
    }
}

fn kill_urban_probe_group(pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pid {
        // SAFETY: the probe child was spawned as the leader of a fresh process
        // group, so a negative pid kills `urban --help` descendants that kept the
        // captured pipes open after the direct child exited.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    #[cfg(windows)]
    if let Some(pid) = pid {
        let _ = std::process::Command::new("taskkill")
            .args(["/F", "/T", "/PID", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
    }
}

/// Pure predicate over `urban --help` text: does this toolkit expose model
/// derivation? Requires **both** capabilities this gate fronts — the
/// `gen --no-models` flag AND the `derive` subcommand (its `--stdout` flag or
/// usage line) — since a single \[`urban_supports_derive`\] gate guards call
/// sites that use each, and the two ship as a unit (nano-ide#92). An OR could
/// mis-detect a toolkit exposing only one and then invoke the other, unsupported.
/// A bare `"derive"` substring is deliberately NOT a marker: the pre-derivation
/// help already contains "derive" in its `gen` description (`urban gen … derive
/// artifacts (migrations, worker-io)`), so it would false-positive on every old
/// toolkit.
fn help_indicates_derive(help: &str) -> bool {
    help.contains("--no-models") && (help.contains("--stdout") || help.contains("urban derive"))
}

/// Pure predicate over `urban --help` text: does this toolkit expose the shared
/// `urban data` op gateway (#522 slice b, ADR 0053)? Matches the `urban data`
/// usage/subcommand marker — the same "subcommand appears in help" shape as the
/// `urban derive` half of [`help_indicates_derive`]. A pre-`data` toolkit lists
/// only `gen`/`run`, so this stays false and routing falls back to the embedded
/// gateway.
fn help_indicates_data(help: &str) -> bool {
    help.contains("urban data")
}

/// The minimum `@nanobpm/urban` release the console drives `urban data --serve`
/// on (#3585): 0.107.6 is the first release carrying nano-ide#662's datasource
/// hardening (root-confined SQLite paths, symlink-aware containment, and an
/// authorizer denying ATTACH/DETACH/load_extension), at parity with the
/// console's own `data_sdk.ts` (#2312). Older toolkits are rejected with an
/// upgrade instruction rather than serving an unhardened datasource.
pub(crate) const URBAN_DATA_MIN_VERSION: (u64, u64, u64) = (0, 107, 6);

/// The toolkit's npm package name.
const URBAN_PACKAGE_NAME: &str = "@nanobpm/urban";

/// Pure predicate: is `version` (a `package.json` semver) at least `floor`?
/// Build metadata (`+…`) is ignored; a pre-release (`-…`) ranks below its
/// release per SemVer, so `0.107.6-rc.1` does not meet a `0.107.6` floor.
/// `None` unless it is strict SemVer 2.0 (no leading zeros in numeric parts,
/// non-empty `[0-9A-Za-z-]+` dot-separated pre-release/build identifiers).
pub(crate) fn version_meets_floor(version: &str, floor: (u64, u64, u64)) -> Option<bool> {
    fn numeric(s: &str) -> Option<u64> {
        if s.is_empty()
            || !s.bytes().all(|b| b.is_ascii_digit())
            || (s.len() > 1 && s.starts_with('0'))
        {
            return None;
        }
        s.parse::<u64>().ok()
    }
    fn idents_ok(s: &str, pre: bool) -> bool {
        s.split('.').all(|id| {
            !id.is_empty()
                && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !(pre && id.bytes().all(|b| b.is_ascii_digit()) && numeric(id).is_none())
        })
    }
    let v = version.trim().trim_start_matches('v');
    let v = match v.split_once('+') {
        Some((head, build)) if idents_ok(build, false) => head,
        Some(_) => return None,
        None => v,
    };
    let (core, pre) = match v.split_once('-') {
        Some((c, p)) if idents_ok(p, true) => (c, true),
        Some(_) => return None,
        None => (v, false),
    };
    let mut parts = core.split('.');
    let major = numeric(parts.next()?)?;
    let minor = numeric(parts.next()?)?;
    let patch = numeric(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    let triple = (major, minor, patch);
    Some(if pre { triple > floor } else { triple >= floor })
}

/// What a resolved `urban` launcher's package says about its version.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ToolkitVersion {
    /// Not inside a resolvable `@nanobpm/urban` install (standalone launcher).
    Standalone,
    /// A resolved package whose `package.json` is unreadable, malformed, or
    /// lacks a string `version` — fails closed.
    Invalid,
    /// The package's `version` string.
    Version(String),
}

/// The `version` of the npm package a resolved `urban` launcher runs, read
/// from the same package directory [`toolkit_identity`] stamps.
pub(crate) fn urban_toolkit_version(urban: &Path) -> ToolkitVersion {
    let read_version = |dir: &Path| {
        std::fs::read(dir.join("package.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
    };
    let version_of = |parsed: Option<serde_json::Value>| match parsed
        .as_ref()
        .and_then(|v| v.get("version"))
        .and_then(|v| v.as_str())
    {
        Some(v) => ToolkitVersion::Version(v.to_owned()),
        None => ToolkitVersion::Invalid,
    };
    // An npm-installed (or `npm link`ed) toolkit is versioned ONLY by the
    // manifest at its own package boundary: a missing or bad manifest there
    // fails closed and never falls back to an enclosing workspace's (#3585).
    if let Some(root) = npm_toolkit_root(urban) {
        return version_of(read_version(&root));
    }
    let Some(dir) = std::fs::canonicalize(urban)
        .ok()
        .and_then(|real| toolkit_package_dir(&real))
    else {
        return ToolkitVersion::Standalone;
    };
    let parsed = read_version(&dir);
    // Outside an npm install, an enclosing manifest counts only if it names
    // itself `@nanobpm/urban`, so a wrapper script inside an app does not
    // inherit the app's version.
    let by_name = parsed
        .as_ref()
        .and_then(|v| v.get("name"))
        .and_then(|v| v.as_str())
        == Some(URBAN_PACKAGE_NAME);
    if !by_name {
        return ToolkitVersion::Standalone;
    }
    version_of(parsed)
}

/// The package boundary of the npm `@nanobpm/urban` install the launcher was
/// reached through, canonicalized. An `npm link`ed toolkit canonicalizes into
/// a checkout (e.g. `packages/urban`) whose path no longer names the package,
/// so recognition considers the original launcher and every symlink hop; the
/// boundary is the `node_modules/@nanobpm/urban` entry itself, never the
/// nearest enclosing manifest (#3585). Bounded hop count guards symlink loops.
fn npm_toolkit_root(urban: &Path) -> Option<std::path::PathBuf> {
    let pkg = Path::new("@nanobpm").join("urban");
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    // The file that actually executes. Every candidate boundary must contain
    // it, so neither a stale sibling install nor an ancestor whose launcher
    // links onward to a different toolkit can version it (#3585).
    let real = std::fs::canonicalize(urban).ok()?;
    let contains_real = |d: &Path| real.starts_with(canon(d));
    // Hop paths are also viewed through a canonical parent, so a launcher
    // reached via a symlinked parent directory is still recognised.
    let views = |p: &Path| {
        let mut v = vec![p.to_path_buf()];
        if let (Some(parent), Some(name)) = (p.parent(), p.file_name())
            && let Ok(cp) = std::fs::canonicalize(parent)
        {
            v.push(cp.join(name));
        }
        v
    };
    let mut cur = urban.to_path_buf();
    for _ in 0..16 {
        // A regular-file shim runs no link target, so its adjacent package
        // guess stands; a symlink hop's guess must contain what it runs.
        let is_link = std::fs::symlink_metadata(&cur).is_ok_and(|m| m.file_type().is_symlink());
        for view in views(&cur).iter().chain(std::iter::once(&real)) {
            if let Some(a) = view
                .ancestors()
                .find(|a| a.ends_with(&pkg) && contains_real(a))
            {
                return Some(canon(a));
            }
            if let Some(d) = npm_shim_targets(view)
                .into_iter()
                .find(|d| std::fs::symlink_metadata(d).is_ok() && (!is_link || contains_real(d)))
            {
                return Some(canon(&d));
            }
        }
        let Ok(target) = std::fs::read_link(&cur) else {
            return None;
        };
        cur = match cur.parent() {
            Some(parent) if target.is_relative() => parent.join(target),
            _ => target,
        };
    }
    None
}

/// Whether the resolved toolkit is new enough for `urban data` (#3585). A
/// resolvable package whose version is below [`URBAN_DATA_MIN_VERSION`], is
/// unparseable, or whose manifest is unreadable/malformed/missing a string
/// `version`, fails. A launcher with no resolvable package manifest (a bare
/// binary on `PATH`, `NANOBPMN_URBAN_BIN` pointing at a standalone script) has
/// no version to check and relies on the `--serve` help gate alone.
pub(crate) fn urban_meets_data_min_version(urban: &Path) -> bool {
    match urban_toolkit_version(urban) {
        ToolkitVersion::Version(v) => {
            version_meets_floor(&v, URBAN_DATA_MIN_VERSION).unwrap_or(false)
        }
        ToolkitVersion::Invalid => false,
        ToolkitVersion::Standalone => true,
    }
}

/// The serve mode is advertised on the `urban data` help line(s).
fn help_indicates_data_serve(help: &str) -> bool {
    help.lines()
        .any(|l| l.contains("urban data") && l.contains("--serve"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #3585: the hardened-datasource floor is 0.107.6.
    #[test]
    fn version_meets_floor_compares_semver() {
        let f = URBAN_DATA_MIN_VERSION;
        assert_eq!(version_meets_floor("0.107.6", f), Some(true));
        assert_eq!(version_meets_floor("0.108.0", f), Some(true));
        assert_eq!(version_meets_floor("1.0.0", f), Some(true));
        assert_eq!(version_meets_floor("0.107.7-rc.1", f), Some(true));
        assert_eq!(version_meets_floor("0.107.5", f), Some(false));
        assert_eq!(version_meets_floor("0.100.0", f), Some(false));
        assert_eq!(version_meets_floor("0.99.99", f), Some(false));
        assert_eq!(version_meets_floor("0.107.6-rc.1", f), Some(false));
        assert_eq!(version_meets_floor("0.107.6+build.5", f), Some(true));
        assert_eq!(version_meets_floor("0.107.6-", f), None);
        assert_eq!(version_meets_floor("garbage", f), None);
        assert_eq!(version_meets_floor("0.107", f), None);
        assert_eq!(version_meets_floor("0.107.6.1", f), None);
        for bad in [
            "0.107.6+",
            "0.107.7-a..b",
            "0.107.7-!!",
            "0.107.7-01",
            "0.107.7+a..b",
            "00.107.6",
        ] {
            assert_eq!(version_meets_floor(bad, f), None, "{bad}");
        }
    }

    /// #3585: an installed toolkit below the floor is refused; at/above passes;
    /// a launcher without a package manifest is not version-gated.
    #[cfg(unix)]
    #[test]
    fn urban_meets_data_min_version_reads_installed_package() {
        let base = std::env::temp_dir().join(format!("urban-minver-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let pkg = base.join("node_modules").join("@nanobpm").join("urban");
        let bin = base.join("node_modules").join(".bin");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        let shim = bin.join("urban");
        std::fs::write(&shim, "#!/bin/sh\n").unwrap();
        std::fs::write(pkg.join("package.json"), r#"{"version":"0.107.5"}"#).unwrap();
        assert!(!urban_meets_data_min_version(&shim));
        std::fs::write(pkg.join("package.json"), r#"{"version":"0.107.6"}"#).unwrap();
        assert!(urban_meets_data_min_version(&shim));
        std::fs::write(pkg.join("package.json"), r#"{"version":"nope"}"#).unwrap();
        assert!(!urban_meets_data_min_version(&shim));
        // Invalid metadata on a resolved package fails closed, never standalone.
        for bad in [
            "not json",
            "{}",
            r#"{"version":107}"#,
            r#"{"version":null}"#,
        ] {
            std::fs::write(pkg.join("package.json"), bad).unwrap();
            assert!(!urban_meets_data_min_version(&shim), "{bad}");
        }
        let lone_dir = base.join("standalone");
        std::fs::create_dir_all(&lone_dir).unwrap();
        let lone = lone_dir.join("lone-urban");
        std::fs::write(&lone, "#!/bin/sh\n").unwrap();
        assert!(urban_meets_data_min_version(&lone));
        // A standalone wrapper inside an app never inherits the app's version.
        let app = base.join("app");
        let scripts = app.join("scripts");
        std::fs::create_dir_all(&scripts).unwrap();
        std::fs::write(
            app.join("package.json"),
            r#"{"name":"my-app","version":"0.1.0"}"#,
        )
        .unwrap();
        let wrapper = scripts.join("urban");
        std::fs::write(&wrapper, "#!/bin/sh\n").unwrap();
        assert!(urban_meets_data_min_version(&wrapper));
        // ...but a launcher inside the toolkit's own package is version-gated.
        std::fs::write(
            app.join("package.json"),
            r#"{"name":"@nanobpm/urban","version":"0.107.5"}"#,
        )
        .unwrap();
        assert!(!urban_meets_data_min_version(&wrapper));
        std::fs::write(app.join("package.json"), r#"{"name":"@nanobpm/urban"}"#).unwrap();
        assert!(!urban_meets_data_min_version(&wrapper));
        // An `npm link`ed toolkit canonicalizes into a checkout whose path does
        // not name the package; bad metadata there still fails closed.
        let checkout = base.join("checkout").join("packages").join("urban");
        std::fs::create_dir_all(checkout.join("dist")).unwrap();
        std::fs::write(checkout.join("dist").join("cli.js"), "#!/bin/sh\n").unwrap();
        let linked_nm = base.join("linked").join("node_modules");
        std::fs::create_dir_all(linked_nm.join("@nanobpm")).unwrap();
        std::fs::create_dir_all(linked_nm.join(".bin")).unwrap();
        std::os::unix::fs::symlink(&checkout, linked_nm.join("@nanobpm").join("urban")).unwrap();
        let linked_shim = linked_nm.join(".bin").join("urban");
        std::os::unix::fs::symlink("../@nanobpm/urban/dist/cli.js", &linked_shim).unwrap();
        for bad in ["not json", "{}", r#"{"version":107}"#] {
            std::fs::write(checkout.join("package.json"), bad).unwrap();
            assert!(!urban_meets_data_min_version(&linked_shim), "linked {bad}");
        }
        std::fs::write(checkout.join("package.json"), r#"{"version":"0.107.5"}"#).unwrap();
        assert!(!urban_meets_data_min_version(&linked_shim));
        std::fs::write(checkout.join("package.json"), r#"{"version":"0.107.6"}"#).unwrap();
        assert!(urban_meets_data_min_version(&linked_shim));
        // A deleted manifest never demotes an install to standalone: both the
        // symlinked (linked) and the regular-file shim fail closed.
        std::fs::remove_file(checkout.join("package.json")).unwrap();
        assert!(!urban_meets_data_min_version(&linked_shim));
        // ...even when an enclosing workspace manifest carries a passing
        // version: the toolkit's own package boundary is authoritative.
        std::fs::write(
            base.join("checkout").join("package.json"),
            r#"{"name":"@nanobpm/urban","version":"1.0.0"}"#,
        )
        .unwrap();
        assert!(!urban_meets_data_min_version(&linked_shim));
        std::fs::remove_file(pkg.join("package.json")).unwrap();
        assert!(!urban_meets_data_min_version(&shim));
        let global = base.join("global");
        std::fs::create_dir_all(global.join("node_modules").join("@nanobpm").join("urban"))
            .unwrap();
        let global_shim = global.join("urban");
        std::fs::write(&global_shim, "#!/bin/sh\n").unwrap();
        assert!(!urban_meets_data_min_version(&global_shim));
        // A symlink launcher next to a newer adjacent install is versioned by
        // the install it actually links to, never the adjacent guess.
        let old_pkg = base
            .join("old")
            .join("node_modules")
            .join("@nanobpm")
            .join("urban");
        std::fs::create_dir_all(old_pkg.join("dist")).unwrap();
        std::fs::write(old_pkg.join("dist").join("cli.js"), "#!/bin/sh\n").unwrap();
        std::fs::write(old_pkg.join("package.json"), r#"{"version":"0.107.5"}"#).unwrap();
        let two = base.join("two");
        let new_pkg = two.join("node_modules").join("@nanobpm").join("urban");
        std::fs::create_dir_all(&new_pkg).unwrap();
        std::fs::write(new_pkg.join("package.json"), r#"{"version":"0.107.6"}"#).unwrap();
        let link_launcher = two.join("urban");
        std::os::unix::fs::symlink(old_pkg.join("dist").join("cli.js"), &link_launcher).unwrap();
        assert!(!urban_meets_data_min_version(&link_launcher));
        // Two hops: `.bin/urban` -> a 0.107.6 package's `dist/cli.js`, which
        // itself links to the 0.107.5 install that actually runs.
        let hop = base.join("hop").join("node_modules");
        let hop_pkg = hop.join("@nanobpm").join("urban");
        std::fs::create_dir_all(hop_pkg.join("dist")).unwrap();
        std::fs::create_dir_all(hop.join(".bin")).unwrap();
        std::fs::write(hop_pkg.join("package.json"), r#"{"version":"0.107.6"}"#).unwrap();
        std::os::unix::fs::symlink(
            old_pkg.join("dist").join("cli.js"),
            hop_pkg.join("dist").join("cli.js"),
        )
        .unwrap();
        let hop_shim = hop.join(".bin").join("urban");
        std::os::unix::fs::symlink("../@nanobpm/urban/dist/cli.js", &hop_shim).unwrap();
        assert!(!urban_meets_data_min_version(&hop_shim));
        // A non-symlink launcher reached through a symlinked parent directory
        // is still versioned by the npm package it lives in.
        let alias = base.join("alias");
        std::os::unix::fs::symlink(&old_pkg, &alias).unwrap();
        let via_alias = alias.join("dist").join("cli.js");
        assert!(!urban_meets_data_min_version(&via_alias));
        std::fs::write(old_pkg.join("package.json"), "not json").unwrap();
        assert!(!urban_meets_data_min_version(&via_alias));
        std::fs::remove_file(old_pkg.join("package.json")).unwrap();
        assert!(!urban_meets_data_min_version(&via_alias));
        let _ = std::fs::remove_dir_all(&base);
    }

    /// #1836: npm shims (Windows `urban.cmd`, regular files) sit outside the
    /// package, so a toolkit-only update must change the identity in both the
    /// local `.bin` and the global-prefix layouts — the enclosing app/pack
    /// manifest above the shim must never stand in for the toolkit's.
    #[test]
    fn toolkit_identity_resolves_npm_shim_layouts() {
        let base = std::env::temp_dir().join(format!("nbpm-urban-shim-{}", std::process::id()));
        std::fs::remove_dir_all(&base).ok();
        // (shim path, package dir) for local and global npm layouts.
        let local_nm = base.join("app").join("node_modules");
        let global = base.join("prefix");
        let cases = [
            (
                local_nm.join(".bin").join("urban.cmd"),
                local_nm.join("@nanobpm").join("urban"),
            ),
            (
                global.join("urban.cmd"),
                global.join("node_modules").join("@nanobpm").join("urban"),
            ),
        ];
        // An enclosing app manifest that never changes.
        std::fs::create_dir_all(base.join("app")).unwrap();
        std::fs::write(base.join("app").join("package.json"), "{}").unwrap();
        std::fs::write(base.join("package.json"), "{}").unwrap();
        for (shim, pkg) in &cases {
            std::fs::create_dir_all(shim.parent().unwrap()).unwrap();
            std::fs::create_dir_all(pkg.join("dist")).unwrap();
            std::fs::write(shim, "@node urban\r\n").unwrap();
            std::fs::write(pkg.join("package.json"), r#"{"version":"0.100.0"}"#).unwrap();
            std::fs::write(pkg.join("dist").join("cli.js"), "a").unwrap();
            let real = std::fs::canonicalize(shim).unwrap();
            assert_eq!(
                toolkit_package_dir(&real),
                Some(std::fs::canonicalize(pkg).unwrap()),
                "shim {shim:?} resolved to the wrong package"
            );
            let before = toolkit_identity(shim);
            std::fs::write(pkg.join("package.json"), r#"{"version":"0.101.0"}"#).unwrap();
            assert_ne!(
                before,
                toolkit_identity(shim),
                "manifest-only update unseen"
            );
            let mid = toolkit_identity(shim);
            std::fs::write(pkg.join("dist").join("cli.js"), "bb").unwrap();
            assert_ne!(
                mid,
                toolkit_identity(shim),
                "implementation-only update unseen"
            );
        }
        // A `.bin` shim whose package is missing never borrows the app manifest.
        let orphan = base.join("orphan").join("node_modules").join(".bin");
        std::fs::create_dir_all(&orphan).unwrap();
        std::fs::write(orphan.join("urban.cmd"), "x").unwrap();
        assert_eq!(toolkit_package_dir(&orphan.join("urban.cmd")), None);
        std::fs::remove_dir_all(&base).ok();
    }

    #[test]
    fn resolve_urban_prefers_explicit_override() {
        // A real override file is returned; a non-existent one is ignored.
        let dir = std::env::temp_dir().join(format!("nbpm-urban-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let fake = dir.join(URBAN_EXE);
        std::fs::write(&fake, b"#!/bin/sh\n").unwrap();

        // Override wins outright, without consulting the pack or PATH.
        assert_eq!(
            resolve_urban(Some(fake.to_str().unwrap()), None, None, None),
            Some(fake.clone())
        );
        // A bogus override falls through (here: to an empty pack/PATH → None),
        // and never returns the bogus path itself.
        assert_eq!(
            resolve_urban(Some("/nonexistent/definitely/not/urban"), None, None, None),
            None
        );
        // An empty override is treated as unset.
        assert_eq!(resolve_urban(Some(""), None, None, None), None);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn resolve_urban_prefers_pack_over_path() {
        // With no override, an installed pack bin is preferred over a PATH hit,
        // and a non-existent pack candidate is skipped in favour of PATH.
        let base = std::env::temp_dir().join(format!("nbpm-urban-pack-{}", std::process::id()));
        let pack_dir = base.join("pack");
        let path_dir = base.join("path");
        std::fs::create_dir_all(&pack_dir).unwrap();
        std::fs::create_dir_all(&path_dir).unwrap();
        let pack_bin = pack_dir.join(URBAN_EXE);
        let path_bin = path_dir.join(URBAN_EXE);
        std::fs::write(&pack_bin, b"#!/bin/sh\n").unwrap();
        std::fs::write(&path_bin, b"#!/bin/sh\n").unwrap();
        let path = std::env::join_paths([path_dir.as_os_str()]).unwrap();

        // Pack present → pack wins over PATH.
        assert_eq!(
            resolve_urban(None, Some(pack_bin.as_path()), None, Some(path.as_os_str())),
            Some(pack_bin.clone())
        );
        // Pack candidate does not exist → fall through to PATH.
        let missing_pack = pack_dir.join("does-not-exist").join(URBAN_EXE);
        assert_eq!(
            resolve_urban(
                None,
                Some(missing_pack.as_path()),
                None,
                Some(path.as_os_str())
            ),
            Some(path_bin)
        );

        std::fs::remove_dir_all(&base).ok();
    }

    #[test]
    fn resolve_urban_prefers_project_local_over_path() {
        // #776: with no override and no pack, a project-local
        // `node_modules/.bin/urban` is discovered and wins over a PATH install.
        let base = std::env::temp_dir().join(format!("nbpm-urban-local-{}", std::process::id()));
        let local_dir = base.join("local");
        let path_dir = base.join("path");
        std::fs::create_dir_all(&local_dir).unwrap();
        std::fs::create_dir_all(&path_dir).unwrap();
        let local_bin = local_dir.join(URBAN_EXE);
        let path_bin = path_dir.join(URBAN_EXE);
        std::fs::write(&local_bin, b"#!/bin/sh\n").unwrap();
        std::fs::write(&path_bin, b"#!/bin/sh\n").unwrap();
        let path = std::env::join_paths([path_dir.as_os_str()]).unwrap();

        // Project-local present → wins over PATH.
        assert_eq!(
            resolve_urban(
                None,
                None,
                Some(local_bin.as_path()),
                Some(path.as_os_str())
            ),
            Some(local_bin.clone())
        );
        // Project-local candidate absent → fall through to PATH.
        let missing_local = local_dir.join("does-not-exist").join(URBAN_EXE);
        assert_eq!(
            resolve_urban(
                None,
                None,
                Some(missing_local.as_path()),
                Some(path.as_os_str())
            ),
            Some(path_bin)
        );

        std::fs::remove_dir_all(&base).ok();
    }

    #[test]
    fn resolve_urban_prefers_pack_over_project_local() {
        // The Studio-pinned pack still wins over a project-local install, so an
        // explicit pack acquisition is authoritative (#520 precedence preserved).
        let base = std::env::temp_dir().join(format!("nbpm-urban-pl-{}", std::process::id()));
        let pack_dir = base.join("pack");
        let local_dir = base.join("local");
        std::fs::create_dir_all(&pack_dir).unwrap();
        std::fs::create_dir_all(&local_dir).unwrap();
        let pack_bin = pack_dir.join(URBAN_EXE);
        let local_bin = local_dir.join(URBAN_EXE);
        std::fs::write(&pack_bin, b"#!/bin/sh\n").unwrap();
        std::fs::write(&local_bin, b"#!/bin/sh\n").unwrap();

        assert_eq!(
            resolve_urban(
                None,
                Some(pack_bin.as_path()),
                Some(local_bin.as_path()),
                None
            ),
            Some(pack_bin)
        );

        std::fs::remove_dir_all(&base).ok();
    }

    #[test]
    fn resolve_urban_falls_through_to_path() {
        // With no override, a `urban` binary on PATH is discovered.
        let dir = std::env::temp_dir().join(format!("nbpm-urban-path-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let bin = dir.join(URBAN_EXE);
        std::fs::write(&bin, b"#!/bin/sh\n").unwrap();

        let path = std::env::join_paths([dir.as_os_str()]).unwrap();
        assert_eq!(
            resolve_urban(None, None, None, Some(path.as_os_str())),
            Some(bin)
        );
        // Nothing on PATH, no override, no pack, no project-local → not available.
        assert_eq!(resolve_urban(None, None, None, None), None);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn help_indicates_derive_discriminates_new_from_old_toolkit() {
        // The pre-derivation toolkit: `derive` appears only inside the `gen`
        // description, so a bare `contains("derive")` would false-positive.
        let old_help = "\
urban — build and run Urban apps (nano.app.json)
  urban gen [--check]               derive artifacts (migrations, worker-io)
  urban run                         materialize + serve the app";
        assert!(
            !help_indicates_derive(old_help),
            "old help must not be read as derivation-capable"
        );

        // The derivation-capable toolkit (nano-ide#92) lists the `derive`
        // subcommand + the `--no-models`/`--stdout` flags.
        let new_help = "\
urban — build and run Urban apps (nano.app.json)
  urban gen [--check] [--no-models]   derive artifacts (migrations, worker-io)
  urban derive [--check|--stdout]     derive executable BPMN from workflows";
        assert!(help_indicates_derive(new_help));
        // Both capabilities must be present: the `gen --no-models` flag AND a
        // `derive`-subcommand marker (`--stdout` or the `urban derive` usage
        // line). A partial help exposing only ONE is NOT derivation-capable — the
        // gate fronts both, so an OR would let the console invoke an unsupported
        // flag/subcommand.
        assert!(!help_indicates_derive("  urban derive [--stdout]"));
        assert!(!help_indicates_derive("gen [--no-models]"));
        // Both markers together ⇒ capable.
        assert!(help_indicates_derive(
            "gen [--no-models]\nurban derive [--stdout]"
        ));
    }

    #[test]
    fn help_indicates_data_discriminates_new_from_old_toolkit() {
        // A pre-`data` toolkit lists only `gen`/`run` — no `urban data` gateway,
        // so routing must fall back to the embedded `data-cli.ts`.
        let old_help = "\
urban — build and run Urban apps (nano.app.json)
  urban gen [--check]               derive artifacts (migrations, worker-io)
  urban run                         materialize + serve the app";
        assert!(
            !help_indicates_data(old_help),
            "old help must not be read as data-op-capable"
        );

        // The `data`-capable toolkit (#522 slice b) lists the `urban data` op
        // gateway subcommand.
        let new_help = "\
urban — build and run Urban apps (nano.app.json)
  urban gen [--check]               derive artifacts (migrations, worker-io)
  urban data                        run a datasource op through the gateway";
        assert!(help_indicates_data(new_help));
        assert!(
            !help_indicates_data_serve(new_help),
            "a pre-0.100 `data` toolkit has no serve mode"
        );
        let serve_help = "\
  urban gen --serve                 (unrelated flag elsewhere)
  urban data [--serve]              run datasource ops (--serve: NDJSON loop)";
        assert!(help_indicates_data_serve(serve_help));
        assert!(!help_indicates_data_serve(
            "  urban data   op gateway\n  urban run --serve   serve app"
        ));
    }

    /// Guards the failure mode where a *failed* `urban --help` (non-zero exit)
    /// gets cached and its error text mis-detected as a capability, routing to a
    /// broken `urban <op>` instead of the embedded fallback. A binary that exits
    /// non-zero — even one whose output contains a capability marker — must be
    /// treated exactly like an absent binary: `urban_supports_data` stays `false`.
    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_ignores_nonzero_exit() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("nbpm-urban-help-nz-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        // A binary that prints a capability marker to stdout but exits non-zero.
        let failing = dir.join("urban-failing");
        std::fs::write(&failing, b"#!/bin/sh\necho 'urban data'\nexit 1\n").unwrap();
        std::fs::set_permissions(&failing, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            urban_help_text(&failing).await.is_none(),
            "non-zero --help exit must not be cached as valid help"
        );
        assert!(
            !urban_supports_data(&failing).await,
            "a failing binary must not be read as data-op-capable"
        );

        // The same marker on a *successful* exit is honoured.
        let ok = dir.join("urban-ok");
        std::fs::write(&ok, b"#!/bin/sh\necho 'urban data'\nexit 0\n").unwrap();
        std::fs::set_permissions(&ok, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            urban_supports_data(&ok).await,
            "a successful --help exposing the marker must be read as capable"
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    /// #1329: a cold-cache burst must not fan out N concurrent `urban --help`
    /// probes — probes are single-flighted so at most one runs at a time and the
    /// rest read the cached result.
    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_is_single_flight_on_cold_cache() {
        let dir = urban_help_scratch("urban-help-burst");
        let stub = dir.join("urban-burst");
        let log = dir.join("probes.log");
        write_probe_stub(
            &stub,
            &format!(
                "#!/bin/sh\necho x >> '{}'\nsleep 0.3\nprintf 'urban data\\n'\n",
                log.display()
            ),
        );
        let probes: Vec<_> = (0..8).map(|_| urban_help_text(&stub)).collect();
        for help in futures_util::future::join_all(probes).await {
            assert!(help.is_some(), "every caller sees the probed help");
        }
        let runs = std::fs::read_to_string(&log).unwrap().lines().count();
        assert_eq!(runs, 1, "cold-cache burst must spawn exactly one probe");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(unix)]
    fn urban_help_scratch(name: &str) -> PathBuf {
        let dir = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("test-scratch")
            .join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    fn write_probe_stub(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[cfg(unix)]
    fn process_alive(pid: i32) -> bool {
        // SAFETY: signal 0 probes process existence without delivering a signal.
        (unsafe { libc::kill(pid, 0) }) == 0
    }

    #[cfg(unix)]
    async fn wait_until_dead(pid: i32) -> bool {
        for _ in 0..20 {
            if !process_alive(pid) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        false
    }

    #[cfg(unix)]
    fn kill_pid(pid: i32) {
        // SAFETY: test cleanup for a pid written by the stub itself.
        unsafe {
            libc::kill(pid, libc::SIGKILL);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_runs_in_tool_dir_not_source_tree() {
        let dir = urban_help_scratch("urban-help-cwd");
        let stub = dir.join("urban-cwd.sh");
        let cwd = std::env::current_dir().unwrap();
        let relative_stub = stub.strip_prefix(&cwd).unwrap();
        let source_sentinel = cwd.join("urban-ran.txt");
        let _ = std::fs::remove_file(&source_sentinel);
        write_probe_stub(
            &stub,
            "#!/bin/sh\nprintf '%s\\n' \"$*\" > urban-ran.txt\npwd >> urban-ran.txt\nprintf 'urban data\\n'\n",
        );

        let help = urban_help_text(relative_stub)
            .await
            .expect("help should be captured");

        assert!(help.contains("urban data"));
        assert!(
            !source_sentinel.exists(),
            "`urban --help` probes must not inherit the test process cwd and dirty the source tree"
        );
        let sentinel = std::fs::read_to_string(dir.join("urban-ran.txt")).unwrap();
        assert_eq!(sentinel.lines().next(), Some("--help"));
        assert!(
            sentinel.contains(&*dir.to_string_lossy()),
            "probe should run beside the stub, not in the crate cwd: {sentinel:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_reaps_descendants_that_keep_pipes_open() {
        let dir = urban_help_scratch("urban-help-reap");
        let stub = dir.join("urban-reap.sh");
        write_probe_stub(
            &stub,
            "#!/bin/sh\n(sleep 30) &\necho $! > bg.pid\nprintf 'urban data\\n'\n",
        );

        let help =
            match tokio::time::timeout(std::time::Duration::from_secs(10), urban_help_text(&stub))
                .await
            {
                Ok(Some(help)) => help,
                Ok(None) => panic!("help should be captured after reaping the descendant"),
                Err(e) => {
                    if let Ok(pid_text) = std::fs::read_to_string(dir.join("bg.pid"))
                        && let Ok(pid) = pid_text.trim().parse()
                    {
                        kill_pid(pid);
                    }
                    panic!("help probe should not hang on descendant-held stdio: {e}");
                }
            };

        assert!(help.contains("urban data"));
        let pid: i32 = std::fs::read_to_string(dir.join("bg.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        if !wait_until_dead(pid).await {
            kill_pid(pid);
            panic!("urban --help descendant {pid} survived the probe");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_timeout_is_bounded_and_not_cached_permanently() {
        let dir = urban_help_scratch("urban-help-timeout");
        let stub = dir.join("urban-timeout.sh");
        write_probe_stub(&stub, "#!/bin/sh\necho $$ > direct.pid\nsleep 30\n");

        let timed_out =
            tokio::time::timeout(std::time::Duration::from_secs(10), urban_help_text(&stub))
                .await
                .expect("hung direct child should be bounded by the probe timeout");

        assert!(
            timed_out.is_none(),
            "a timed-out probe should not produce help text"
        );
        let pid: i32 = std::fs::read_to_string(dir.join("direct.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        if !wait_until_dead(pid).await {
            kill_pid(pid);
            panic!("timed-out urban --help child {pid} survived the probe");
        }

        // The timeout outcome is cached only for a short TTL (so a concurrent
        // burst shares it), not permanently: once the TTL lapses a later caller
        // re-probes, so a recovered binary is not blacklisted for the process
        // lifetime.
        tokio::time::sleep(help_pipe_timeout() + std::time::Duration::from_millis(200)).await;
        write_probe_stub(&stub, "#!/bin/sh\nprintf 'urban data\\n'\n");
        let help = urban_help_text(&stub)
            .await
            .expect("timeout miss must not be cached permanently");
        assert!(help.contains("urban data"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1329: a timed-out probe must be *shared* with callers already waiting on
    /// the single-flight lock, not re-run by each one. With a hung `urban
    /// --help`, an N-caller burst must spawn exactly one probe and every caller
    /// must observe the timeout — not serialize into N full probes (roughly
    /// N × timeout of delay outside gateway admission and its timeout).
    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_timeout_is_shared_with_concurrent_callers() {
        let dir = urban_help_scratch("urban-help-timeout-burst");
        let stub = dir.join("urban-timeout-burst.sh");
        let log = dir.join("probes.log");
        write_probe_stub(
            &stub,
            &format!("#!/bin/sh\necho x >> '{}'\nsleep 30\n", log.display()),
        );

        let probes: Vec<_> = (0..8).map(|_| urban_help_text(&stub)).collect();
        for help in futures_util::future::join_all(probes).await {
            assert!(help.is_none(), "every caller observes the probe timeout");
        }
        let runs = std::fs::read_to_string(&log).unwrap().lines().count();
        assert_eq!(
            runs, 1,
            "a concurrent burst on a hung probe must spawn exactly one probe, not N"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn urban_help_probe_cancellation_reaps_child_and_readers() {
        let dir = urban_help_scratch("urban-help-cancel");
        let stub = dir.join("urban-cancel.sh");
        write_probe_stub(&stub, "#!/bin/sh\necho $$ > direct.pid\nsleep 30\n");
        let probe_stub = stub.clone();

        let probe = tokio::spawn(async move { urban_help_text(&probe_stub).await });
        let pid_file = dir.join("direct.pid");
        for _ in 0..100 {
            if pid_file.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let pid: i32 = std::fs::read_to_string(&pid_file)
            .expect("probe child should have started")
            .trim()
            .parse()
            .unwrap();

        probe.abort();
        let _ = probe.await;

        if !wait_until_dead(pid).await {
            kill_pid(pid);
            panic!("cancelled urban --help child {pid} survived the probe");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
