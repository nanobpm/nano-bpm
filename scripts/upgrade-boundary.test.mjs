// Tests for scripts/upgrade-boundary.mjs and the upgrade harness's old-ref
// selection (#2132). Run: node --test scripts/upgrade-boundary.test.mjs

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { LEDGER_PATH, effectiveHeadVersion, straddledBoundary } from "./upgrade-boundary.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const ledger = { boundaries: [{ version: "0.12.0" }, { version: "0.16.0" }] };

test("straddle rule matches cluster_join (low < B <= high)", () => {
  assert.equal(straddledBoundary(ledger, "0.13.0", "0.15.0"), null);
  assert.equal(straddledBoundary(ledger, "0.13.0", "0.16.0"), "0.16.0");
  assert.equal(straddledBoundary(ledger, "0.16.0", "0.16.1"), null);
  assert.equal(straddledBoundary(ledger, "v0.11.9", "v0.17.0"), "0.12.0");
  assert.equal(straddledBoundary(ledger, "0.17.0", "0.13.0"), "0.16.0");
  assert.equal(straddledBoundary(ledger, "0.12.0", "0.12.0"), null);
});

test("reads the real ledger (no duplicated boundary list)", () => {
  const real = JSON.parse(readFileSync(LEDGER_PATH, "utf8"));
  const versions = real.boundaries.map((b) => b.version);
  assert.ok(versions.length > 0);
  // Lower endpoint: the preceding recorded boundary (or 0.0.0), so any valid
  // patch/minor/major ledger addition keeps this green.
  const sorted = [...versions].sort((x, y) => {
    const [a, b] = [x, y].map((v) => v.split(".").map(Number));
    return a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
  });
  const last = sorted[sorted.length - 1];
  const prev = sorted.length > 1 ? sorted[sorted.length - 2] : "0.0.0";
  assert.equal(straddledBoundary(real, prev, last), last);
});

test("malformed ledgers fail closed (throw, never 'no boundary')", () => {
  for (const bad of [{}, { boundaries: null }, { boundaries: {} }, null, { boundaries: [null] }, { boundaries: [{}] }]) {
    assert.throws(() => straddledBoundary(bad, "0.1.0", "0.2.0"));
  }
});

test("CLI exit codes", () => {
  const cli = resolve(root, "scripts/upgrade-boundary.mjs");
  const hit = spawnSync("node", [cli, "straddled", "0.0.27", "0.0.28"], { encoding: "utf8" });
  assert.equal(hit.status, 10);
  assert.equal(hit.stdout.trim(), "0.0.28");
  const none = spawnSync("node", [cli, "straddled", "0.0.28", "0.0.28"], { encoding: "utf8" });
  assert.equal(none.status, 11);
  assert.equal(none.stdout, "");
  // Importing the module (CLI block skipped) exits 0, which is not a verdict.
  const imp = spawnSync("node", ["-e", `import(${JSON.stringify(cli)})`], { encoding: "utf8" });
  assert.equal(imp.status, 0, imp.stderr);
  assert.equal(spawnSync("node", [cli, "bogus"]).status, 2);
});

test("harness derives boundaries from the ledger helper, not a local list", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  assert.match(sh, /upgrade-boundary\.mjs" straddled/);
  assert.doesNotMatch(sh, /0\.16\.0|0\.12\.0/);
});

test("CLI fails closed with a distinct code on errors", () => {
  const cli = resolve(root, "scripts/upgrade-boundary.mjs");
  assert.equal(spawnSync("node", [cli, "straddled", "0.1.0", "0.2.0", "/nonexistent/ledger.json"]).status, 3);
  assert.equal(spawnSync("node", [cli, "straddled", "not-a-version", "0.2.0"]).status, 3);
  assert.equal(spawnSync("node", [cli, "straddled", "0.1.0", ""]).status, 2);
  const dir = mkdtempSync(resolve(tmpdir(), "ub-"));
  const empty = resolve(dir, "ledger.json");
  writeFileSync(empty, "{}");
  assert.equal(spawnSync("node", [cli, "straddled", "0.1.0", "0.2.0", empty]).status, 3);
  rmSync(dir, { recursive: true, force: true });
});

test("harness fails closed on helper errors and empty NEW_VERSION", () => {
  const sh = resolve(root, "scripts/upgrade-harness.sh");
  const bad = spawnSync("bash", [sh, "build-old", "/tmp/unused", "v0.0.1"], {
    env: { ...process.env, NANO_UPGRADE_NEW_VERSION: "garbage" }, encoding: "utf8",
  });
  assert.notEqual(bad.status, 0);
  assert.match(bad.stderr, /upgrade-boundary check failed/);
  const src = readFileSync(sh, "utf8");
  assert.match(src, /could not determine HEAD's release version/);
});

test("harness rejects an explicit straddling tag", () => {
  const sh = resolve(root, "scripts/upgrade-harness.sh");
  const r = spawnSync("bash", [sh, "build-old", "/tmp/unused", "v0.0.27"], {
    env: { ...process.env, NANO_UPGRADE_NEW_VERSION: "0.0.28" }, encoding: "utf8",
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /crosses upgrade boundary v0\.0\.28/);
});

// Behavioral fixture (#2132): a throwaway git repo with copies of the harness
// scripts, a ledger with one boundary at 0.2.0, tag v0.1.0 lacking the feature
// and tag v0.2.0 carrying it. Exercises cmd_old_ref's boundary filtering for
// real instead of grepping its source.
// modelFeature: the feature is a model-shape capability, named in
// model_capability.rs only.
function harnessFixture({ bigFeatureFile = false, modelFeature = false } = {}) {
  const dir = mkdtempSync(resolve(tmpdir(), "ub-repo-"));
  const git = (...a) => execFileSync("git", ["-C", dir, ...a], { encoding: "utf8" });
  git("init", "-q");
  git("config", "user.email", "t@example.com");
  git("config", "user.name", "t");
  git("config", "commit.gpgsign", "false");
  git("config", "tag.gpgsign", "false");
  mkdirSync(resolve(dir, "scripts"));
  for (const f of ["upgrade-harness.sh", "upgrade-boundary.mjs", "allowlist-version.mjs", "lib-cargo-target-dir.sh", "lib-require-bash.sh"]) {
    copyFileSync(resolve(root, "scripts", f), resolve(dir, "scripts", f));
  }
  const ledgerFile = resolve(dir, "engine-core/examples/determinism/upgrade-boundaries.json");
  mkdirSync(dirname(ledgerFile), { recursive: true });
  writeFileSync(ledgerFile, JSON.stringify({ boundaries: [{ version: "0.2.0" }] }));
  const feat = resolve(dir, "server/crates/nano-falcon-protocol/src/cluster_join.rs");
  mkdirSync(dirname(feat), { recursive: true });
  writeFileSync(feat, "const F: &[&str] = &[];\n");
  git("add", "-A");
  git("commit", "-qm", "old");
  git("tag", "v0.1.0");
  // bigFeatureFile: the feature name sits at the top of a file far larger than
  // a pipe buffer, so a `git show | grep -q` probe dies of SIGPIPE (#2669).
  const pad = bigFeatureFile ? "// pad\n".repeat(400_000) : "";
  const model = resolve(dir, "engine-core/src/model_capability.rs");
  mkdirSync(dirname(model), { recursive: true });
  writeFileSync(modelFeature ? model : feat, 'const F: &[&str] = &["feat-x"];\n' + pad);
  git("add", "-A");
  git("commit", "-qm", "new");
  git("tag", "v0.2.0");
  // The published releases: the harness refreshes its tags from here.
  const origin = mkdtempSync(resolve(tmpdir(), "ub-origin-"));
  execFileSync("git", ["init", "-q", "--bare", origin]);
  git("remote", "add", "origin", origin);
  git("push", "-q", "--tags", "origin");
  const sh = resolve(dir, "scripts/upgrade-harness.sh");
  const run = (args, newVersion) => spawnSync("bash", [sh, ...args], {
    env: { ...process.env, NANO_UPGRADE_NEW_VERSION: newVersion, NANO_UPGRADE_FEATURE: "feat-x" },
    encoding: "utf8",
  });
  const cleanup = () => {
    for (const d of [dir, origin]) rmSync(d, { recursive: true, force: true });
  };
  return { dir, origin, run, cleanup };
}

test("old-ref returns a compatible feature-lacking tag", () => {
  const f = harnessFixture();
  try {
    // v0.1.0 -> 0.1.5 crosses no boundary.
    const r = f.run(["old-ref"], "0.1.5");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), "v0.1.0");
  } finally { f.cleanup(); }
});

test("old-ref never mistakes a feature-carrying tag for one lacking it (pipefail + grep -q SIGPIPE)", () => {
  const f = harnessFixture({ bigFeatureFile: true });
  try {
    // v0.2.0 carries feat-x; v0.1.0 straddles the 0.2.0 boundary -> no candidate.
    for (let i = 0; i < 5; i++) {
      const r = f.run(["old-ref"], "0.2.5");
      assert.equal(r.status, 0, r.stderr);
      assert.equal(r.stdout.trim(), "", "a tag carrying the feature must never be the old ref");
    }
  } finally { f.cleanup(); }
});

test("old-ref reads model-shape capabilities (#4850)", () => {
  const f = harnessFixture({ modelFeature: true });
  try {
    // v0.2.0 carries feat-x; v0.1.0 straddles the 0.2.0 boundary -> no candidate.
    const r = f.run(["old-ref"], "0.2.5");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), "", "a tag carrying the feature must never be the old ref");
  } finally { f.cleanup(); }
});

test("old-ref yields nothing for a straddling candidate; run skips, build-old fails", () => {
  const f = harnessFixture();
  try {
    // v0.1.0 -> 0.2.1 crosses the 0.2.0 boundary.
    const r = f.run(["old-ref"], "0.2.1");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout, "");
    assert.match(r.stderr, /crosses upgrade boundary v0\.2\.0/);

    // `run` must skip before building or running anything: no server/ dir
    // exists in the fixture, so reaching cargo would fail.
    const run = f.run(["run", resolve(f.dir, "out")], "0.2.1");
    assert.equal(run.status, 0, run.stderr);
    assert.match(run.stderr, /upgrade scenarios skipped/);
    assert.doesNotMatch(run.stderr, /old release for/);
    assert.ok(!existsSync(resolve(f.dir, "out")));

    const build = f.run(["build-old", resolve(f.dir, "out")], "0.2.1");
    assert.notEqual(build.status, 0);
    assert.match(build.stderr, /no rolling-upgradable old release/);
  } finally { f.cleanup(); }
});

test("NANO_UPGRADE_ALLOW_UNRELEASED falls back to the newest base commit lacking the feature (#2404)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    // Commit A: records a 0.3.0 boundary while Cargo still says 0.2.0, and
    // lacks feat-y. Commit B: adds feat-y. Tag v0.2.0 lacks feat-y but
    // straddles 0.3.0, so only the unreleased commit A can roll onto HEAD.
    writeFileSync(resolve(f.dir, "engine-core/examples/determinism/upgrade-boundaries.json"),
      JSON.stringify({ boundaries: [{ version: "0.2.0" }, { version: "0.3.0" }] }));
    mkdirSync(resolve(f.dir, "server"), { recursive: true });
    writeFileSync(resolve(f.dir, "server/Cargo.toml"), '[package]\nversion = "0.2.0"\n');
    git("add", "-A");
    git("commit", "-qm", "boundary");
    const a = git("rev-parse", "HEAD").trim();
    writeFileSync(resolve(f.dir, "server/crates/nano-falcon-protocol/src/cluster_join.rs"),
      'const F: &[&str] = &["feat-x", "feat-y"];\n');
    git("commit", "-qam", "feat-y");
    const sh = resolve(f.dir, "scripts/upgrade-harness.sh");
    const run = (extra) => spawnSync("bash", [sh, "old-ref"], {
      env: { ...process.env, NANO_UPGRADE_NEW_VERSION: "0.3.0", NANO_UPGRADE_FEATURE: "feat-y", ...extra },
      encoding: "utf8",
    });
    const off = run({});
    assert.equal(off.status, 0, off.stderr);
    assert.equal(off.stdout, "");
    const on = run({ NANO_UPGRADE_ALLOW_UNRELEASED: "1" });
    assert.equal(on.status, 0, on.stderr);
    assert.equal(on.stdout.trim(), a);
    assert.match(on.stderr, /using unreleased commit/);
  } finally { f.cleanup(); }
});

test("standby-ref follows the published release, not HEAD's version (#4335)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const src = resolve(f.dir, "server/src/standby/handover.rs");
    const missing = f.run(["standby-ref"], "0.2.0");
    assert.notEqual(missing.status, 0, "a HEAD without the marker fails closed");
    assert.match(missing.stderr, /update the standby source marker/);

    mkdirSync(dirname(src), { recursive: true });
    writeFileSync(src, 'const DRAIN_PATH: &str = "/standby/v1/handover/drain";\n' + "// pad\n".repeat(100_000));
    git("add", "-A");
    git("commit", "-qm", "the source side");
    // The release PR bumps HEAD to 0.3.0 while v0.2.0 is still the newest
    // published release: skip and say why, before building anything.
    for (const args of [["standby-ref"], ["standby-run", resolve(f.dir, "out")]]) {
      const r = f.run(args, "0.3.0");
      assert.equal(r.status, 0, r.stderr);
      assert.equal(r.stdout, "");
      assert.match(r.stderr, /newest release v0\.2\.0 has no standby source side yet/);
    }
    assert.ok(!existsSync(resolve(f.dir, "out")));

    // Tagged in this clone only: not a release, so HEAD is never its own source.
    git("tag", "v0.3.0");
    const local = f.run(["standby-ref"], "0.3.0");
    assert.equal(local.status, 0, local.stderr);
    assert.equal(local.stdout, "");
    assert.match(local.stderr, /newest release v0\.2\.0 has no standby source side yet/);

    // Published, but still HEAD itself: not an older build, so not a source.
    git("push", "-q", "origin", "v0.3.0");
    const same = f.run(["standby-ref"], "0.3.0");
    assert.equal(same.status, 0, same.stderr);
    assert.equal(same.stdout, "");

    // The next commit has a source, across a boundary too.
    git("commit", "-q", "--allow-empty", "-m", "after the release");
    const r = f.run(["standby-ref"], "0.3.0");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), "v0.3.0");

    // No release tags (a shallow clone) is an error, never a skip.
    git("tag", "-d", "v0.1.0", "v0.2.0", "v0.3.0");
    git("push", "-q", "origin", ":v0.1.0", ":v0.2.0", ":v0.3.0");
    const none = f.run(["standby-ref"], "0.3.0");
    assert.notEqual(none.status, 0);
    assert.match(none.stderr, /no release tag older than HEAD in its history/);
  } finally { f.cleanup(); }
});

test("a failed tag refresh is an error, never a skip or a stale release", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    // Everything each command looks for in HEAD, and not in the newest tag.
    const add = (path, text) => {
      mkdirSync(dirname(resolve(f.dir, path)), { recursive: true });
      writeFileSync(resolve(f.dir, path), text);
    };
    add("engine-core/src/event.rs", "pub enum Event {\n    Old,\n}\n");
    git("add", "-A");
    git("commit", "-qm", "events");
    git("tag", "v0.2.1");
    add("engine-core/src/event.rs", "pub enum Event {\n    Old,\n    EnforcementPolicyFenced,\n}\n");
    add("server/src/standby/handover.rs", 'const DRAIN_PATH: &str = "/standby/v1/handover/drain";\n');
    git("add", "-A");
    git("commit", "-qm", "the source side");
    // Published, but this clone has not seen the tag yet.
    git("tag", "v0.3.0");
    git("push", "-q", "--tags", "origin");
    git("tag", "-d", "v0.3.0");
    git("commit", "-q", "--allow-empty", "-m", "after the release");

    const refs = [["old-ref", "feat-y"], ["tls-ref"], ["downgrade-ref"], ["standby-ref"]];
    git("remote", "set-url", "origin", resolve(f.dir, "no-such-origin"));
    for (const args of [...refs, ["standby-run", resolve(f.dir, "out")]]) {
      const r = f.run(args, "0.3.0");
      assert.notEqual(r.status, 0, `${args[0]} trusted stale tags: ${r.stdout}${r.stderr}`);
      assert.equal(r.stdout, "", args[0]);
      assert.match(r.stderr, /could not refresh the release tags/, args[0]);
      assert.doesNotMatch(r.stderr, /::notice::/, args[0]);
    }
    assert.ok(!existsSync(resolve(f.dir, "out")));

    // The same clone, once it can refresh, finds the published release.
    git("remote", "set-url", "origin", f.origin);
    const r = f.run(["standby-ref"], "0.3.0");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), "v0.3.0");
    for (const args of refs) {
      const ok = f.run(args, "0.3.0");
      assert.equal(ok.status, 0, `${args[0]}: ${ok.stderr}`);
    }
  } finally { f.cleanup(); }
});

test("no command chooses a tag that origin does not have", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const add = (path, text) => {
      mkdirSync(dirname(resolve(f.dir, path)), { recursive: true });
      writeFileSync(resolve(f.dir, path), text);
    };
    add("engine-core/src/event.rs", "pub enum Event {\n    Old,\n}\n");
    add("server/src/standby/handover.rs", 'const DRAIN_PATH: &str = "/standby/v1/handover/drain";\n');
    git("add", "-A");
    git("commit", "-qm", "a release every command accepts");
    git("tag", "v0.2.1");
    git("push", "-q", "origin", "v0.2.1");
    // The same content under a newer tag that was never pushed.
    git("commit", "-q", "--allow-empty", "-m", "unpublished");
    git("tag", "v0.2.2");
    add("engine-core/src/event.rs", "pub enum Event {\n    Old,\n    EnforcementPolicyFenced,\n}\n");
    git("commit", "-qam", "HEAD");

    const refs = [["old-ref", "feat-y"], ["tls-ref"], ["downgrade-ref"], ["standby-ref"]];
    for (const [when, want] of [["before", "v0.2.1"], ["after", "v0.2.2"]]) {
      if (when === "after") git("push", "-q", "origin", "v0.2.2");
      for (const args of refs) {
        const r = f.run(args, "0.2.5");
        assert.equal(r.status, 0, `${args[0]}: ${r.stderr}`);
        assert.equal(r.stdout.trim(), want, `${args[0]} ${when} v0.2.2 is published`);
      }
    }
  } finally { f.cleanup(); }
});

test("the harness lists release tags from origin only, in one place", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  assert.doesNotMatch(sh, /\btag (--list|-l)\b/);
  assert.equal(sh.match(/ls-remote --/g)?.length, 1);
});

test("the marker standby-ref looks for is in this tree", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  const path = /^STANDBY_SRC=(.+)$/m.exec(sh)[1];
  const mark = /^STANDBY_MARK='(.+)'$/m.exec(sh)[1];
  assert.ok(readFileSync(resolve(root, path), "utf8").includes(mark));
});

test("a crashing boundary helper fails closed (never reads as 'no boundary')", () => {
  const f = harnessFixture();
  try {
    // Remove the helper's import so node dies with its own uncaught-error exit.
    rmSync(resolve(f.dir, "scripts/allowlist-version.mjs"));
    const r = f.run(["old-ref"], "0.1.5");
    assert.notEqual(r.status, 0);
    assert.equal(r.stdout, "");
    assert.match(r.stderr, /upgrade-boundary check failed/);
  } finally { f.cleanup(); }
});

test("CLI runs when invoked through a symlink (no silent exit-0 no-op)", () => {
  const dir = mkdtempSync(resolve(tmpdir(), "ub-link-"));
  try {
    const link = resolve(dir, "ub.mjs");
    symlinkSync(resolve(root, "scripts/upgrade-boundary.mjs"), link);
    const r = spawnSync("node", [link, "straddled", "0.0.27", "0.0.28"], { encoding: "utf8" });
    assert.equal(r.status, 10, r.stderr);
    assert.equal(r.stdout.trim(), "0.0.28");
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("a helper that exits 0 without a verdict (CLI skipped) fails closed", () => {
  const f = harnessFixture();
  try {
    // Simulate isMain() false: the module loads but never runs its CLI block.
    writeFileSync(resolve(f.dir, "scripts/upgrade-boundary.mjs"), "// CLI skipped\n");
    const r = f.run(["old-ref"], "0.1.5");
    assert.notEqual(r.status, 0);
    assert.equal(r.stdout, "");
    assert.match(r.stderr, /upgrade-boundary check failed \(exit 0\)/);
  } finally { f.cleanup(); }
});

test("HEAD counts boundaries recorded ahead of the release bump (#2224)", () => {
  // Cargo still says 0.15.0, but the 0.16.0 boundary is already merged.
  assert.equal(effectiveHeadVersion(ledger, "0.15.0"), "0.16.0");
  assert.equal(straddledBoundary(ledger, "0.13.0", effectiveHeadVersion(ledger, "0.15.0")), "0.16.0");
  assert.equal(effectiveHeadVersion(ledger, "0.16.0"), "0.16.0");
  assert.equal(effectiveHeadVersion(ledger, "0.17.2"), "0.17.2");
  assert.throws(() => effectiveHeadVersion(ledger, "garbage"));
  const cli = resolve(root, "scripts/upgrade-boundary.mjs");
  const r = spawnSync("node", [cli, "head-version", "0.0.1"], { encoding: "utf8" });
  assert.equal(r.status, 0, r.stderr);
  assert.ok(r.stdout.trim().length > 0);
  assert.equal(spawnSync("node", [cli, "head-version", "bad"]).status, 3);
  assert.equal(spawnSync("node", [cli, "head-version"]).status, 2);
});

test("harness derives HEAD's version through the ledger, not Cargo.toml alone", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  assert.match(sh, /upgrade-boundary\.mjs" head-version/);
});

test("a tag carrying the feature is never misread as lacking it (SIGPIPE under pipefail, #2691)", () => {
  // `git show REF:FILE | grep -qF NAME` under `set -o pipefail`: grep -q exits
  // on the first match, git show dies of SIGPIPE (exit 141) while still
  // writing, the pipeline fails and `!` reads the tag as LACKING the feature.
  // The harness then picked a build that already ships the latch as the "old"
  // binary, and both latch scenarios failed together, intermittently. A large
  // file with the name on line 1 makes the SIGPIPE deterministic.
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const feat = resolve(f.dir, "server/crates/nano-falcon-protocol/src/cluster_join.rs");
    writeFileSync(feat, 'const F: &[&str] = &["feat-x"];\n' + "// filler\n".repeat(400_000));
    git("commit", "-qam", "big");
    git("tag", "v0.2.1");
    git("push", "-q", "origin", "v0.2.1");
    for (let i = 0; i < 5; i++) {
      const r = f.run(["old-ref"], "0.2.5");
      assert.equal(r.status, 0, r.stderr);
      assert.equal(r.stdout.trim(), "", `a feature-carrying tag was chosen: ${r.stdout}`);
    }
  } finally { f.cleanup(); }
});

for (const what of ["blob", "tree"]) {
  test(`an unreadable ${what} at a tag fails closed, never reads as "lacking the feature" (#2691)`, () => {
    // `cat-file -e` fails for a corrupt/missing object as well as for an
    // absent path; treating that as "absent" picked the tag as the old binary.
    const f = harnessFixture();
    try {
      const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
      const featRel = "server/crates/nano-falcon-protocol/src/cluster_join.rs";
      writeFileSync(resolve(f.dir, featRel), 'const F: &[&str] = &["feat-x"]; // unique\n');
      git("commit", "-qam", "unique");
      git("tag", "v0.2.1");
      git("push", "-q", "origin", "v0.2.1");
      const oid = what === "blob"
        ? git("rev-parse", `v0.2.1:${featRel}`).trim()
        : git("rev-parse", `v0.2.1:${dirname(featRel)}`).trim();
      rmSync(resolve(f.dir, ".git/objects", oid.slice(0, 2), oid.slice(2)), { force: true });
      const r = f.run(["old-ref"], "0.2.5");
      assert.notEqual(r.status, 0, `unreadable ${what} accepted: ${r.stdout}`);
      assert.doesNotMatch(r.stdout, /v0\.2\.1/);
    } finally { f.cleanup(); }
  });
}

test("no `producer | grep -q` in a pipefail shell script (SIGPIPE reads a match as failure, #2691)", () => {
  // Defect class guard: under `set -o pipefail`, an early-exiting `grep -q`
  // makes a still-writing producer die of SIGPIPE, so a MATCH can turn the
  // pipeline's status into a failure. Use `grep -q PAT <<<"$(producer)"` (or
  // a captured variable) instead.
  const offenders = [];
  for (const dir of ["scripts", ".githooks"]) {
    const abs = resolve(root, dir);
    if (!existsSync(abs)) continue;
    for (const name of readdirSync(abs)) {
      const path = resolve(abs, name);
      if (!statSync(path).isFile()) continue;
      const src = readFileSync(path, "utf8");
      if (!/^#!.*\b(ba)?sh\b/.test(src) || !/pipefail/.test(src)) continue;
      src.split("\n").forEach((line, i) => {
        if (/^\s*#/.test(line)) return;
        if (/\|\s*grep\s+(-[A-Za-z]*q|--quiet|--silent)/.test(line)) offenders.push(`${dir}/${name}:${i + 1}: ${line.trim()}`);
      });
    }
  }
  assert.deepEqual(offenders, []);
});

test("go-live-ref takes the newest release with go-live, else the commit that added it (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const src = resolve(f.dir, "server/src/standby/history_check.rs");
    const commit = (text) => {
      writeFileSync(src, text);
      git("add", "-A");
      git("commit", "-qm", text);
      return git("rev-parse", "HEAD").trim();
    };
    // Only a tag that origin has is a release.
    const publish = () => git("push", "-q", "--tags", "origin");
    const ref = () => {
      publish();
      const r = f.run(["go-live-ref"], "0.3.0");
      assert.equal(r.status, 0, r.stderr);
      return r.stdout.trim();
    };
    assert.notEqual(f.run(["go-live-ref"], "0.3.0").status, 0, "HEAD without go-live fails");

    mkdirSync(dirname(src), { recursive: true });
    const added = commit("added");
    commit("changed");
    assert.equal(ref(), added);

    // A release that has it takes over, also across an upgrade boundary.
    git("tag", "v0.2.1");
    commit("changed again");
    assert.equal(ref(), "v0.2.1");
    git("tag", "v0.2.10");
    commit("and again");
    assert.equal(ref(), "v0.2.10");

    // A newer release cut without go-live does not hide an older one with it.
    git("rm", "-q", "server/src/standby/history_check.rs");
    git("commit", "-qm", "removed");
    git("tag", "v0.2.11");
    mkdirSync(dirname(src), { recursive: true });
    commit("restored");
    assert.equal(ref(), "v0.2.10");

    // HEAD's own release is not an older build (a nightly run of a tagged HEAD).
    git("tag", "v0.2.12");
    assert.equal(ref(), "v0.2.10");
    git("tag", "-a", "-m", "annotated", "v0.2.13");
    assert.equal(ref(), "v0.2.10");

    // A build without go-live is refused as the source before anything is built.
    const r = f.run(["go-live-run", resolve(f.dir, "out"), "v0.1.0"], "0.3.0");
    assert.notEqual(r.status, 0);
    assert.match(r.stderr, /cannot be the source/);
    assert.ok(!existsSync(resolve(f.dir, "out")));
  } finally { f.cleanup(); }
});

test("go-live-ref never resolves to HEAD itself (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const src = resolve(f.dir, "server/src/standby/history_check.rs");
    mkdirSync(dirname(src), { recursive: true });
    writeFileSync(src, "added");
    git("add", "-A");
    git("commit", "-qm", "added");
    // HEAD is the commit that added go-live, tagged or not: no older build has it.
    for (const tag of [null, "v0.2.1"]) {
      if (tag) {
        git("tag", tag);
        git("push", "-q", "origin", tag);
      }
      const r = f.run(["go-live-ref"], "0.3.0");
      assert.notEqual(r.status, 0, `resolved to ${r.stdout}`);
      assert.equal(r.stdout, "");
      assert.match(r.stderr, /no build older than HEAD/);
    }

    // A shallow clone hides HEAD's history, so nothing can be derived there.
    writeFileSync(src, "changed");
    git("commit", "-qam", "changed");
    const shallow = resolve(f.dir, "shallow");
    execFileSync("git", ["clone", "-q", "--depth", "1", `file://${f.dir}`, shallow]);
    const r = spawnSync("bash", [resolve(shallow, "scripts/upgrade-harness.sh"), "go-live-ref"], {
      env: { ...process.env, NANO_UPGRADE_NEW_VERSION: "0.3.0" },
      encoding: "utf8",
    });
    assert.notEqual(r.status, 0, `resolved to ${r.stdout}`);
    assert.equal(r.stdout, "");
    assert.match(r.stderr, /shallow/);
  } finally { f.cleanup(); }
});

test("go-live-ref skips builds that speak the older go-live messages, also after a merge of main (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" }).trim();
    const commit = (file, text) => {
      mkdirSync(dirname(resolve(f.dir, file)), { recursive: true });
      writeFileSync(resolve(f.dir, file), text);
      git("add", "-A");
      git("commit", "-qm", text);
      return git("rev-parse", "HEAD");
    };
    // Has go-live, but it lacks the history comparison (#4608).
    const older = commit("server/src/standby/handover.rs", "first go-live");
    git("tag", "v0.2.1");
    git("push", "-q", "origin", "v0.2.1");
    git("branch", "feature");
    const added = commit("server/src/standby/history_check.rs", "new messages");
    git("checkout", "-q", "feature");
    commit("server/marker", "a change");
    git("merge", "-q", "--no-edit", added);
    commit("server/marker", "another change");

    const r = f.run(["go-live-ref"], "0.3.0");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), added);
    for (const ref of [older, "v0.2.1"]) {
      const refused = f.run(["go-live-run", resolve(f.dir, "out"), ref], "0.3.0");
      assert.notEqual(refused.status, 0);
      assert.match(refused.stderr, /cannot be the source/);
    }
  } finally { f.cleanup(); }
});

test("tls-ref skips a release tag on HEAD itself (#4568)", () => {
  const f = harnessFixture();
  try {
    // v0.2.0 is HEAD: linking it with this build would test one build only.
    const r = f.run(["tls-ref"], "0.1.5");
    assert.equal(r.status, 0, r.stderr);
    assert.equal(r.stdout.trim(), "v0.1.0");
  } finally { f.cleanup(); }
});

test("no older build is chosen when Git cannot list or place the candidates (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" }).trim();
    const write = (file, text) => {
      mkdirSync(dirname(resolve(f.dir, file)), { recursive: true });
      writeFileSync(resolve(f.dir, file), text);
    };
    const seglog = "server/crates/nano-server-storage/src/seglog.rs";
    const event = "engine-core/src/event.rs";
    const history = "read-model/src/store/history/sqlite.rs";
    write(history, "// none\n");
    write(seglog, "// none\n");
    write(event, "pub enum Event {\n    Other,\n}\n");
    write("engine-core/src/model.rs", "// none\n");
    write("server/Cargo.toml", '[package]\nversion = "0.2.1"\n');
    git("add", "-A");
    git("commit", "-qm", "a release without the features");
    git("tag", "v0.2.1");
    git("push", "-q", "origin", "v0.2.1");
    write(seglog, "const STAGED_BASE_PREFIX: &str = \"\";\n");
    write(event, "pub enum Event {\n    EnforcementPolicyFenced,\n}\n");
    write("engine-core/src/model.rs", "Compensating(\n");
    write(history, 'const SEGMENT_WITH_ROWIDS: &str = "x";\n');
    write("server/src/standby/history_check.rs", "added");
    git("add", "-A");
    git("commit", "-qm", "all features");
    write("server/marker", "HEAD");
    git("add", "-A");
    git("commit", "-qm", "head");

    // A git that fails, as on a damaged repository, for one subcommand.
    const tools = resolve(f.dir, "tools");
    mkdirSync(tools);
    const real = execFileSync("which", ["git"], { encoding: "utf8" }).trim();
    writeFileSync(resolve(tools, "git"), `#!/usr/bin/env bash
for arg in "$@"; do
  if [ "$arg" = "$FAILING" ]; then echo "fatal: $FAILING is broken" >&2; exit 128; fi
done
exec "${real}" "$@"
`, { mode: 0o755 });
    const run = (cmd, failing, newVersion = "0.2.5") =>
      spawnSync("bash", [resolve(f.dir, "scripts/upgrade-harness.sh"), cmd], {
        env: {
          ...process.env, PATH: `${tools}:${process.env.PATH}`, FAILING: failing,
          NANO_UPGRADE_NEW_VERSION: newVersion, NANO_UPGRADE_FEATURE: "feat-x",
          NANO_UPGRADE_ALLOW_UNRELEASED: "1", NANO_UPGRADE_BASE_REF: "HEAD",
        },
        encoding: "utf8",
      });
    const refused = (cmd, failing, r) => {
      assert.notEqual(r.status, 0, `${cmd} resolved to '${r.stdout}' without ${failing}`);
      assert.equal(r.stdout, "", `${cmd} without ${failing}`);
      assert.ok(r.stderr.includes(`fatal: ${failing} is broken`), `${cmd}: ${r.stderr}`);
    };
    for (const cmd of ["old-ref", "tls-ref", "downgrade-ref", "adoption-ref", "adhoc-ref", "go-live-ref", "history-split-ref"]) {
      // The control: it resolves with a git that works. v0.1.0 lacks feat-x.
      const ok = run(cmd, "none", cmd === "old-ref" ? "0.1.5" : "0.2.5");
      assert.equal(ok.status, 0, `${cmd}: ${ok.stderr}`);
      assert.notEqual(ok.stdout, "", cmd);
      for (const failing of ["ls-remote", "fetch", "merge-base"]) refused(cmd, failing, run(cmd, failing));
    }
    // The unreleased fallback of `old-ref` lists commits instead of tags.
    refused("old-ref", "rev-list", run("old-ref", "rev-list"));
  } finally { f.cleanup(); }
});

test("no scenario accepts an explicit REF that is HEAD itself (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" });
    const src = resolve(f.dir, "server/src/standby/history_check.rs");
    mkdirSync(dirname(src), { recursive: true });
    writeFileSync(src, "added");
    writeFileSync(resolve(f.dir, "server/Cargo.toml"), '[package]\nversion = "0.2.1"\n');
    git("add", "-A");
    git("commit", "-qm", "added");
    git("tag", "v0.2.1");
    git("tag", "-a", "-m", "annotated", "v0.2.2");
    const out = resolve(f.dir, "out");
    for (const cmd of ["go-live-run", "downgrade-run", "tls-run", "run", "build-old"]) {
      for (const ref of ["HEAD", git("rev-parse", "HEAD").trim(), "v0.2.1", "v0.2.2"]) {
        // The other releases of `downgrade-run`: the fixture has no source to derive them from.
        const more = cmd === "downgrade-run" ? ["v0.1.0", "v0.1.0"] : [];
        const r = f.run([cmd, out, ref, ...more], "0.2.5");
        assert.notEqual(r.status, 0, `${cmd} ${ref}`);
        assert.match(r.stderr, /is HEAD itself/, `${cmd} ${ref}`);
        assert.ok(!existsSync(out), `${cmd} ${ref} started a build`);
      }
    }
  } finally { f.cleanup(); }
});

test("the old binary is cached by commit, so a REF that moved is built again (#4568)", () => {
  const f = harnessFixture();
  try {
    const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" }).trim();
    const commit = (text) => {
      writeFileSync(resolve(f.dir, "server/marker"), text);
      git("add", "-A");
      git("commit", "-qm", text);
      return git("rev-parse", "HEAD");
    };
    // Stand-ins for the build: the "binary" holds the marker of its source.
    const tools = resolve(f.dir, "tools");
    mkdirSync(tools);
    const tool = (name, body) => writeFileSync(resolve(tools, name), `#!/usr/bin/env bash\nset -eu\n${body}\n`, { mode: 0o755 });
    tool("make", ":");
    tool("cargo", `if [ "$1" = metadata ]; then echo "{\\"target_directory\\":\\"$CARGO_TARGET_DIR\\"}"; exit; fi
mkdir -p "$CARGO_TARGET_DIR/debug"
echo built >> "$CARGO_TARGET_DIR/builds"
install -m 755 marker "$CARGO_TARGET_DIR/debug/nanobpm-gateway-rest-server"`);
    writeFileSync(resolve(f.dir, ".git/info/exclude"), "/tools/\n/out/\n");
    writeFileSync(resolve(f.dir, "server/Cargo.toml"), '[package]\nversion = "0.2.1"\n');
    const out = resolve(f.dir, "out");
    const build = (ref) => {
      const r = spawnSync("bash", [resolve(f.dir, "scripts/upgrade-harness.sh"), "build-old", out, ref], {
        env: { ...process.env, PATH: `${tools}:${process.env.PATH}`, NANO_UPGRADE_NEW_VERSION: "0.2.5" },
        encoding: "utf8",
      });
      assert.equal(r.status, 0, r.stderr);
      return readFileSync(r.stdout.trim(), "utf8");
    };
    const builds = () => readFileSync(resolve(out, "old-target/builds"), "utf8").trim().split("\n").length;

    const one = commit("one");
    const two = commit("two");
    commit("three");
    assert.equal(build("HEAD~1"), "two");
    commit("four");
    assert.equal(build("HEAD~1"), "three");

    git("tag", "v0.2.1", one);
    assert.equal(build("v0.2.1"), "one");
    git("tag", "-f", "-a", "-m", "corrected", "v0.2.1", two);
    assert.equal(build("v0.2.1"), "two");
    // One build per commit, whatever names it.
    assert.equal(builds(), 3);
  } finally { f.cleanup(); }
});

test("CI caches the old binary by commit, not by a tag that can move (#4568)", () => {
  const yml = readFileSync(resolve(root, ".github/workflows/upgrade-harness.yml"), "utf8");
  const keys = yml.match(/key: upgrade-harness-old-bin-.*/g);
  assert.ok(keys?.length >= 4);
  for (const key of keys) {
    assert.match(key, /steps\.old\.outputs\.commit \}\}$/);
    // The downgrade job caches three binaries: each part is a commit.
    for (const [, part] of key.matchAll(/steps\.old\.outputs\.(\w+)/g)) assert.match(part, /^((adoption|adhoc)_)?commit$/);
  }
  assert.equal(yml.match(/echo "commit=\$commit" >> "\$GITHUB_OUTPUT"/g)?.length, keys.length, "each job sets it");
});

// A published release v0.2.1 with go-live, stand-ins for curl (serves `files`
// by URL), rustc, make and cargo, and one more commit as HEAD.
function publishedFixture() {
  const f = harnessFixture();
  const git = (...a) => execFileSync("git", ["-C", f.dir, ...a], { encoding: "utf8" }).trim();
  const write = (file, text, options) => {
    mkdirSync(dirname(resolve(f.dir, file)), { recursive: true });
    writeFileSync(resolve(f.dir, file), text, options);
  };
  const asset = "nanobpm-gateway-rest-server-testos-x64";
  write(".github/c8ctl-build-matrix.json", JSON.stringify([{ target: "x86_64-testos", asset }]));
  write("read-model/src/store/history/sqlite.rs", "// no mark\n");
  write("server/src/standby/history_check.rs", "added");
  write("server/src/standby/handover.rs", 'const DRAIN_PATH: &str = "/standby/v1/handover/drain";\n');
  git("add", "-A");
  git("commit", "-qm", "go-live");
  git("tag", "v0.2.1");
  git("push", "-q", "origin", "v0.2.1");
  write("server/marker", "HEAD");
  git("add", "-A");
  git("commit", "-qm", "head");
  const tool = (name, body) => write(`tools/${name}`, `#!/usr/bin/env bash\nset -eu\n${body}\n`, { mode: 0o755 });
  tool("curl", `while [ $# -gt 1 ]; do if [ "$1" = -o ]; then to="$2"; fi; shift; done
echo "$1" >> "$FIXTURE/requests"
if [ -f "$FIXTURE/files/\${1##*/}" ]; then cp "$FIXTURE/files/\${1##*/}" "$to"; else echo partial > "$to"; exit 22; fi`);
  tool("rustc", 'echo "host: ${FAKE_HOST:-x86_64-testos}"');
  tool("make", "exit 0");
  tool("cargo", `case "$1" in
  metadata) echo "{\\"target_directory\\":\\"$CARGO_TARGET_DIR\\"}" ;;
  build) mkdir -p "$CARGO_TARGET_DIR/debug"; echo "source build" > "$CARGO_TARGET_DIR/debug/nanobpm-gateway-rest-server"
    chmod +x "$CARGO_TARGET_DIR/debug/nanobpm-gateway-rest-server"; echo built >> "$FIXTURE/builds" ;;
  test) case "$*" in
    *--list*) [ -z "\${NO_TESTS:-}" ] || exit 0
      case "$*" in *history_split_e2e*) echo "cross_release::cross_release_files: test"; exit 0 ;; esac
      echo "standby_go_live::cross_release::cross_release_one: test"
      echo "standby_go_live::move_node::a_loaded_node_upgrades_through_a_standby: test" ;;
    *) old="\${NANO_UPGRADE_OLD_BIN:-$NANOBPMN_PREVIOUS_RELEASE_BIN}"; [ -x "$old" ]
      echo "ran with: $(cat "$old")"; echo "$*" >> "$FIXTURE/tests" ;;
  esac ;;
esac`);
  const binary = "published binary";
  const sum = createHash("sha256").update(binary).digest("hex");
  const publish = ({ content = binary, sums = `${sum}  ${asset}\n${"0".repeat(64)}  other-${asset}\n` } = {}) => {
    rmSync(resolve(f.dir, "files"), { recursive: true, force: true });
    mkdirSync(resolve(f.dir, "files"));
    if (content !== null) write(`files/${asset}`, content);
    if (sums !== null) write("files/SHA256SUMS", sums);
  };
  publish();
  const out = resolve(f.dir, "out");
  const harness = (cmd, refs = [], env = {}) => spawnSync("bash", [resolve(f.dir, "scripts/upgrade-harness.sh"), cmd, out, ...refs], {
    env: { ...process.env, PATH: `${resolve(f.dir, "tools")}:${process.env.PATH}`, FIXTURE: f.dir, NANO_UPGRADE_NEW_VERSION: "0.2.5", ...env },
    encoding: "utf8",
  });
  const goLive = (refs, env) => harness("go-live-run", refs, env);
  const lines = (name) => existsSync(resolve(f.dir, name)) ? readFileSync(resolve(f.dir, name), "utf8").trim().split("\n") : [];
  return { ...f, git, out, asset, sum, publish, harness, goLive, lines };
}

test("go-live-run runs a release's published binary, checked against SHA256SUMS (#5033)", () => {
  const f = publishedFixture();
  try {
    const url = `https://github.com/jwulf/c8ctl-plugin-nano/releases/download/nanobpmn-v0.2.1`;
    for (const refs of [[], ["v0.2.1"], ["refs/tags/v0.2.1"]]) {
      const r = f.goLive(refs);
      assert.equal(r.status, 0, r.stderr);
      assert.match(r.stdout, /ran with: published binary/);
      assert.match(r.stderr, /all run with the published binary of v0\.2\.1 as the older source:\n {2}standby_go_live::cross_release::cross_release_one\n/);
    }
    assert.deepEqual(f.lines("builds"), [], "nothing is built from source");
    // Downloaded once; the checksums are read on every run.
    assert.deepEqual(f.lines("requests"), [
      `${url}/SHA256SUMS`, `${url}/${f.asset}`, `${url}/SHA256SUMS`, `${url}/SHA256SUMS`,
    ]);
    // A kept binary that was changed is downloaded again, not run.
    writeFileSync(resolve(f.out, "published/v0.2.1", f.asset), "changed");
    const again = f.goLive();
    assert.equal(again.status, 0, again.stderr);
    assert.match(again.stdout, /ran with: published binary/);
  } finally { f.cleanup(); }
});

test("the go-live scenarios are found in any module, and none found is an error (#4733)", () => {
  const f = publishedFixture();
  try {
    const moved = f.harness("standby-run");
    assert.equal(moved.status, 0, moved.stderr);
    assert.match(moved.stdout, /ran with: source build/);
    // `--exact` needs the whole path of the test.
    assert.match(f.lines("tests").at(-1), / standby_go_live::move_node::a_loaded_node_upgrades_through_a_standby -- --exact /);
    for (const [cmd, scenario] of [["go-live-run", "cross_release_"], ["standby-run", "a_loaded_node_upgrades_through_a_standby"]]) {
      const none = f.harness(cmd, [], { NO_TESTS: "1" });
      assert.notEqual(none.status, 0, cmd);
      assert.ok(none.stderr.includes(`standby_go_live_e2e has no ${scenario} tests`), none.stderr);
      assert.doesNotMatch(none.stdout, /ran with/, cmd);
    }
  } finally { f.cleanup(); }
});

test("history-split-run takes the newest release without the rowid mark, as published (#5141)", () => {
  const f = publishedFixture();
  try {
    writeFileSync(resolve(f.dir, "read-model/src/store/history/sqlite.rs"), 'const SEGMENT_WITH_ROWIDS: &str = "x";\n');
    f.git("add", "-A");
    f.git("commit", "-qm", "rowids");
    f.git("tag", "v0.2.2");
    f.git("push", "-q", "origin", "v0.2.2");
    const r = f.harness("history-split-run");
    assert.equal(r.status, 0, r.stderr);
    assert.match(r.stdout, /ran with: published binary/);
    assert.match(r.stderr, /all run with the published binary of v0\.2\.1 as the older source:\n {2}cross_release::cross_release_files\n/);
    assert.match(f.lines("tests").at(-1), /--test history_split_e2e -- --ignored .*cross_release_$/);
    const none = f.harness("history-split-run", [], { NO_TESTS: "1" });
    assert.notEqual(none.status, 0);
    assert.ok(none.stderr.includes("history_split_e2e has no cross_release_ tests"), none.stderr);
  } finally { f.cleanup(); }
});

test("the mark that history-split-ref looks for is in the source (#5141)", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  const src = readFileSync(resolve(root, /^HISTORY_SPLIT_SRC=(.+)$/m.exec(sh)[1]), "utf8");
  assert.ok(src.includes(/^HISTORY_SPLIT_MARK='(.+)'$/m.exec(sh)[1]));
});

test("go-live-run fails on a missing or different published binary, and never builds the release instead (#5033)", () => {
  const f = publishedFixture();
  try {
    const line = `${f.sum}  ${f.asset}\n`;
    const cases = [
      ["no checksums", { sums: null }, /could not download \S+\/SHA256SUMS; not building from source/],
      ["no asset", { content: null }, new RegExp(`could not download \\S+/${f.asset}; not building from source`)],
      ["another binary", { content: "tampered" }, /has SHA-256 \w{64}, but its SHA256SUMS says/],
      ["not listed", { sums: `${f.sum}  other-${f.asset}\n` }, /does not list \S+ exactly once/],
      ["listed twice", { sums: line + line }, /does not list \S+ exactly once/],
      ["no such platform", {}, /publishes no server binary for riscv-testos/, { FAKE_HOST: "riscv-testos" }],
    ];
    for (const [what, release, message, env] of cases) {
      f.publish(release);
      const r = f.goLive([], env);
      assert.notEqual(r.status, 0, what);
      assert.match(r.stderr, message, what);
      assert.doesNotMatch(r.stdout, /ran with/, what);
      assert.deepEqual(f.lines("builds"), [], what);
      assert.ok(!existsSync(resolve(f.out, "published/v0.2.1", f.asset)), `${what}: nothing unchecked is kept`);
    }
  } finally { f.cleanup(); }
});

test("go-live-run builds a commit from source and says so (#5033)", () => {
  const f = publishedFixture();
  try {
    const commit = f.git("rev-parse", "HEAD~1");
    const r = f.goLive([commit]);
    assert.equal(r.status, 0, r.stderr);
    assert.match(r.stdout, /ran with: source build/);
    assert.ok(r.stderr.includes(`all run with a source build of ${commit} as the older source:\n  standby_go_live::cross_release::cross_release_one\n`), r.stderr);
    assert.deepEqual(f.lines("requests"), []);
  } finally { f.cleanup(); }
});

test("go-live-run builds a REF that only starts like a release tag from source (#5033)", () => {
  const f = publishedFixture();
  try {
    f.git("branch", "v0.2.1-fix", "HEAD~1");
    for (const ref of ["v0.2.1^{commit}", "refs/tags/v0.2.1^{commit}", "v0.2.1~0", "v0.2.1-fix"]) {
      const r = f.goLive([ref]);
      assert.equal(r.status, 0, `${ref}: ${r.stderr}`);
      assert.match(r.stdout, /ran with: source build/, ref);
      assert.deepEqual(f.lines("requests"), [], ref);
    }
  } finally { f.cleanup(); }
});

test("the harness downloads from where the publish workflow uploads (#5033)", () => {
  const sh = readFileSync(resolve(root, "scripts/upgrade-harness.sh"), "utf8");
  const yml = readFileSync(resolve(root, ".github/workflows/publish-c8ctl-binaries.yml"), "utf8");
  assert.equal(/^PUBLISHED_REPO=(.+)$/m.exec(sh)[1], /^ {2}PLUGIN_REPO: (\S+)$/m.exec(yml)[1]);
  const prefix = /^PUBLISHED_PREFIX=(.+)$/m.exec(sh)[1];
  assert.ok(yml.includes(`verify-published-release.sh "$PLUGIN_REPO" "${prefix}$GITHUB_REF_NAME"`));
  assert.ok(existsSync(resolve(root, /^BUILD_MATRIX=(.+)$/m.exec(sh)[1])));
});
