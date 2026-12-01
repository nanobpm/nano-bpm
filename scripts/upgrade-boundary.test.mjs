// Tests for scripts/upgrade-boundary.mjs and the upgrade harness's old-ref
// selection (#2132). Run: node --test scripts/upgrade-boundary.test.mjs

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { LEDGER_PATH, straddledBoundary } from "./upgrade-boundary.mjs";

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
  const last = versions[versions.length - 1];
  const [maj, min] = last.split(".").map(Number);
  assert.equal(straddledBoundary(real, `${maj}.${min - 1}.0`, last), last);
});

test("CLI exit codes", () => {
  const cli = resolve(root, "scripts/upgrade-boundary.mjs");
  const out = execFileSync("node", [cli, "straddled", "0.0.27", "0.0.28"], { encoding: "utf8" });
  assert.equal(out.trim(), "0.0.28");
  assert.equal(spawnSync("node", [cli, "straddled", "0.0.28", "0.0.28"]).status, 1);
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
