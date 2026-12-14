// Guard (#3087): PR runs must not save the multi-GB build caches, main's small
// dependency caches must be kept alive, and a cold feel-scala fetch must fail
// with one clear message. PR-branch caches are restorable only by that PR; when
// they filled the repo's 10 GB Actions cache, GitHub's LRU eviction dropped
// main's shared `m2-*-nano-bernd-*` / `feel-scala-*` entries and required jobs
// hit Maven Central 429s.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { chmodSync, mkdtempSync, readFileSync, readdirSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { assess } from './cache-usage.mjs';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const read = (p) => readFileSync(join(root, p), 'utf8');
const MAIN_ONLY = "save-if: ${{ github.ref == 'refs/heads/main' }}";

/** True when a workflow's top-level `on:` triggers include pull_request. */
export function triggersOnPullRequest(text) {
  const lines = text.split('\n');
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(/^(?:on|"on"|'on'):(.*)$/);
    if (!m) continue;
    if (/\bpull_request\b/.test(m[1])) return true;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      if (l.trim() && !l.trim().startsWith('#') && !/^\s/.test(l)) break;
      if (/^\s+-?\s*pull_request\b/.test(l)) return true;
    }
  }
  return false;
}

/** Files that run on pull_request: every PR-triggered workflow and every composite action. */
function prSurfaces() {
  const wfDir = join(root, '.github', 'workflows');
  const workflows = readdirSync(wfDir)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((f) => join('.github', 'workflows', f))
    .filter((p) => triggersOnPullRequest(read(p)));
  const actions = readdirSync(join(root, '.github', 'actions'))
    .map((d) => join('.github', 'actions', d, 'action.yml'))
    .filter((p) => existsSync(join(root, p)));
  return [...workflows, ...actions];
}

test('triggersOnPullRequest reads the top-level on: block', () => {
  assert.ok(triggersOnPullRequest('on:\n  pull_request:\n    paths: [x]\njobs: {}\n'));
  assert.ok(triggersOnPullRequest('on: [push, pull_request]\n'));
  assert.ok(triggersOnPullRequest('on:\n  - push\n  - pull_request\n'));
  assert.ok(!triggersOnPullRequest('on:\n  schedule:\n    - cron: x\njobs:\n  pull_request: {}\n'));
  assert.ok(!triggersOnPullRequest('on:\n  pull_request_target:\n'));
});

test('prSurfaces covers every PR-triggered workflow, not only ci.yml', () => {
  const s = prSurfaces();
  assert.ok(s.includes('.github/workflows/ci.yml'));
  assert.ok(s.includes('.github/workflows/zeebe-fuzz-nightly.yml'));
});

/** Swatinem/rust-cache uses whose `with:` block lacks the main-only save-if. */
export function rustCacheWithoutSaveIf(text) {
  const lines = text.split('\n');
  const bad = [];
  for (let i = 0; i < lines.length; i++) {
    if (!/uses:\s*Swatinem\/rust-cache@/.test(lines[i])) continue;
    const ind = lines[i].search(/uses:/) - 1; // key column, whether or not the line opens the step
    let ok = false;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      if (l.trim() && l.match(/^\s*/)[0].length <= ind) break;
      if (l.trim() === MAIN_ONLY) ok = true;
    }
    if (!ok) bad.push(`line ${i + 1}`);
  }
  return bad;
}

test('rustCacheWithoutSaveIf flags a missing save-if and accepts the main-only one', () => {
  const bad = '      - uses: Swatinem/rust-cache@abc # v2\n        with:\n          workspaces: x\n      - run: y\n';
  const good = `      - uses: Swatinem/rust-cache@abc # v2\n        with:\n          ${MAIN_ONLY}\n      - run: y\n`;
  assert.deepEqual(rustCacheWithoutSaveIf(bad), ['line 1']);
  assert.deepEqual(rustCacheWithoutSaveIf(good), []);
  // `uses:` as a sibling key after `- if:` (composite actions).
  const sib = `    - if: x\n      uses: Swatinem/rust-cache@abc # v2\n      with:\n        ${MAIN_ONLY}\n    - run: y\n`;
  assert.deepEqual(rustCacheWithoutSaveIf(sib), []);
  assert.deepEqual(rustCacheWithoutSaveIf(sib.replace(MAIN_ONLY, 'workspaces: x')), ['line 2']);
});

test('every PR-reachable Swatinem/rust-cache saves only on main', () => {
  for (const p of prSurfaces()) assert.deepEqual(rustCacheWithoutSaveIf(read(p)), [], p);
});

test('the Lean and Aeneas caches restore everywhere but save only on main', () => {
  const ci = read('.github/workflows/ci.yml');
  for (const key of ['lean-${{', 'aeneas-${{']) {
    // No combined actions/cache (which saves on every PR) for these keys.
    // Line scan (no nested-quantifier regex: that backtracks catastrophically).
    const lines = ci.split('\n');
    for (let i = 0; i < lines.length; i++) {
      if (!/uses: actions\/cache@[0-9a-f]{40}/.test(lines[i])) continue;
      for (let j = i + 1; j < Math.min(lines.length, i + 14); j++) {
        if (/^\s*- /.test(lines[j])) break;
        assert.ok(!lines[j].trim().startsWith(`key: ${key}`), `${key} must not use the combined actions/cache (line ${i + 1})`);
      }
    }
  }
  for (const id of ['lean-cache', 'aeneas-cache']) {
    assert.match(ci, new RegExp(`id: ${id}\\n\\s+uses: actions/cache/restore@`));
    assert.match(ci, new RegExp(`if: github.ref == 'refs/heads/main' && steps.${id}.outputs.cache-hit != 'true'\\n\\s+uses: actions/cache/save@`));
  }
});

test('the keepalive workflow touches the same dependency cache keys ci.yml uses', () => {
  const ci = read('.github/workflows/ci.yml');
  const ka = read('.github/workflows/cache-keepalive.yml');
  assert.match(ka, /schedule:/);
  for (const key of [
    "key: m2-${{ runner.os }}-nano-bernd-${{ steps.mvnver.outputs.v }}-${{ hashFiles('clients/nano-bernd-jvm/pom.xml') }}-ok",
    "key: feel-scala-${{ hashFiles('formal/parity/zeebe-pin.json') }}",
  ]) {
    assert.ok(ci.includes(key), `ci.yml lost ${key}`);
    assert.ok(ka.includes(key), `keepalive must touch ${key}`);
  }
  assert.match(ka, /node scripts\/cache-usage\.mjs/);
});

test('assess warns above the threshold only', () => {
  const GB = 1024 ** 3;
  assert.equal(assess({ active_caches_size_in_bytes: 13 * GB, active_caches_count: 658 }).over, true);
  assert.equal(assess({ active_caches_size_in_bytes: 7 * GB, active_caches_count: 20 }).over, false);
  assert.match(assess({ active_caches_size_in_bytes: 13 * GB, active_caches_count: 658 }).line, /13\.00 GB of 10 GB \(130%\) in 658 entries/);
  assert.throws(() => assess({}), /missing/);
});

test('fetch-feel-scala.sh stops with one clear error when a download fails', () => {
  const pin = JSON.parse(read('formal/parity/zeebe-pin.json'));
  const dir = mkdtempSync(join(tmpdir(), 'feel-fetch-'));
  const bin = join(dir, 'bin');
  const cache = join(dir, 'cache');
  mkdirSync(bin);
  mkdirSync(cache);
  // Seed the pom so the version derives offline; every curl then "429s".
  writeFileSync(join(cache, `parent-pom-${pin.sha}.xml`), '<version.feel-scala>1.2.3</version.feel-scala>\n');
  writeFileSync(join(bin, 'curl'), '#!/bin/sh\necho "curl: (22) The requested URL returned error: 429" >&2\nexit 22\n');
  chmodSync(join(bin, 'curl'), 0o755);
  const r = spawnSync('bash', [join(root, 'formal/feel-scala/fetch-feel-scala.sh')], {
    encoding: 'utf8',
    env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, FEEL_SCALA_CACHE: cache },
  });
  assert.notEqual(r.status, 0);
  assert.equal(r.stdout, '');
  assert.match(r.stderr, /FAIL: could not download org\/camunda\/feel\/feel-engine\/1\.2\.3\/feel-engine-1\.2\.3-complete\.jar\.sha1 from any mirror/);
  assert.doesNotMatch(r.stderr, /No such file|cut:/);
  assert.equal((r.stderr.match(/FAIL:/g) || []).length, 1);
  assert.equal(existsSync(join(cache, 'feel-engine-1.2.3-complete.jar.sha1')), false);
});

test('fetch-feel-scala.sh fails cleanly on a completely cold cache (#3087)', () => {
  const pin = JSON.parse(read('formal/parity/zeebe-pin.json'));
  const dir = mkdtempSync(join(tmpdir(), 'feel-fetch-cold-'));
  const bin = join(dir, 'bin');
  const cache = join(dir, 'cache');
  mkdirSync(bin);
  mkdirSync(cache);
  // No seeded pom: the parent-pom download goes through fetch(), and every curl "429s".
  writeFileSync(join(bin, 'curl'), '#!/bin/sh\necho "curl: (22) The requested URL returned error: 429" >&2\nexit 22\n');
  chmodSync(join(bin, 'curl'), 0o755);
  const r = spawnSync('bash', [join(root, 'formal/feel-scala/fetch-feel-scala.sh')], {
    encoding: 'utf8',
    env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, FEEL_SCALA_CACHE: cache },
  });
  assert.notEqual(r.status, 0);
  assert.equal(r.stdout, '');
  assert.match(r.stderr, /FAIL: download failed: /);
  assert.doesNotMatch(r.stderr, /No such file|cut:|could not derive/);
  assert.equal((r.stderr.match(/FAIL:/g) || []).length, 1);
  assert.equal(existsSync(join(cache, `parent-pom-${pin.sha}.xml`)), false);
  assert.equal(existsSync(join(cache, `parent-pom-${pin.sha}.xml.tmp`)), false);
  assert.deepEqual(readdirSync(cache), []);
});

test("no workflow overrides the Maven retry policy from .mvn/maven.config (#3087)", () => {
  for (const f of readdirSync(join(root, ".github/workflows")).filter((n) => /\.ya?ml$/.test(n))) {
    const text = read(`.github/workflows/${f}`);
    assert.doesNotMatch(text, /-D(?:aether|maven\.wagon)\.[\w.]*retryHandler/, `${f} overrides retryHandler; keep it in .mvn/maven.config`);
  }
});

test("cache-keepalive reports usage even when warm-up fails (#3087)", () => {
  const text = read(".github/workflows/cache-keepalive.yml");
  assert.match(text, /- name: Report Actions cache usage\n(?:\s+#.*\n)*\s+if: always\(\)/);
});

test("zeebe trace checks fall back to a cold build on a cache miss (#3087)", () => {
  for (const f of [".github/workflows/zeebe-fuzz-nightly.yml", ".github/workflows/zeebe-conformance-nightly.yml"]) {
    const y = readFileSync(f, "utf8");
    assert.match(y, /- id: traces-cache\n\s+uses: actions\/cache\/restore@/, f);
    assert.doesNotMatch(y, /NANO_TRACES_OFFLINE: '1'/, `${f}: unconditional offline fails PRs on a cache miss`);
    // Offline on a cache hit or when the run-scoped PR warm-up artifact was restored.
    assert.match(
      y,
      /NANO_TRACES_OFFLINE: \$\{\{ \(steps\.traces-cache\.outputs\.cache-hit == 'true' \|\| steps\.traces-artifact\.outcome == 'success'\) && '1' \|\| '' \}\}/,
      f,
    );
  }
});
