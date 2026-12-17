// Offline tests for ensureModelJars' mirror fallback (#3143, follow-up from
// https://github.com/nanobpm/nano-bpm/pull/3112). A stubbed downloader stands
// in for curl, so these need no network and no JVM.
// Run with `node --test formal/harvest/*.test.mjs`.

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { ensureModelJars, MAVEN_CENTRAL_SOURCES } from './harvest.mjs';

const BODY = 'jar-bytes';
const ARTIFACT = {
  groupId: 'io.example', artifactId: 'model', version: '1.0',
  sha256: createHash('sha256').update(BODY).digest('hex'),
};
const REL = 'io/example/model/1.0/model-1.0.jar';
const MIRROR = `${MAVEN_CENTRAL_SOURCES[0]}/${REL}`;
const CENTRAL = `${MAVEN_CENTRAL_SOURCES[1]}/${REL}`;

function withCache(fn) {
  const dir = mkdtempSync(join(tmpdir(), 'harvest-jars-'));
  try { return fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
}

/** Stub downloader: `failing` URLs write a truncated part file, then throw. */
function stub(failing) {
  const calls = [];
  const download = (url, out) => {
    calls.push(url);
    if (failing.has(url)) {
      writeFileSync(out, 'trunc');
      throw new Error(`stub failure for ${url}`);
    }
    writeFileSync(out, BODY);
  };
  return { calls, download };
}

test('mirror is tried first and is the only source on success', () => withCache((dir) => {
  const s = stub(new Set());
  const [jar] = ensureModelJars(dir, { download: s.download, artifacts: [ARTIFACT] });
  assert.deepEqual(s.calls, [MIRROR]);
  assert.equal(readFileSync(jar, 'utf8'), BODY);
  assert.deepEqual(readdirSync(join(dir, 'lib')), ['model-1.0.jar']);
}));

test('mirror failure falls back to Central', () => withCache((dir) => {
  const s = stub(new Set([MIRROR]));
  const [jar] = ensureModelJars(dir, { download: s.download, artifacts: [ARTIFACT] });
  assert.deepEqual(s.calls, [MIRROR, CENTRAL]);
  assert.equal(readFileSync(jar, 'utf8'), BODY);
  assert.deepEqual(readdirSync(join(dir, 'lib')), ['model-1.0.jar']);
}));

test('both sources failing throws and never caches a jar', () => withCache((dir) => {
  const s = stub(new Set([MIRROR, CENTRAL]));
  assert.throws(
    () => ensureModelJars(dir, { download: s.download, artifacts: [ARTIFACT] }),
    /stub failure for .*repo1\.maven\.org/,
  );
  assert.deepEqual(s.calls, [MIRROR, CENTRAL]);
  assert.equal(existsSync(join(dir, 'lib', 'model-1.0.jar')), false);
  assert.deepEqual(readdirSync(join(dir, 'lib')), []);
  // A later run must download again, not treat a failed transfer as cached.
  const ok = stub(new Set());
  ensureModelJars(dir, { download: ok.download, artifacts: [ARTIFACT] });
  assert.deepEqual(ok.calls, [MIRROR]);
}));

test('a cache hit makes no download calls', () => withCache((dir) => {
  ensureModelJars(dir, { download: stub(new Set()).download, artifacts: [ARTIFACT] });
  const s = stub(new Set());
  const [jar] = ensureModelJars(dir, { download: s.download, artifacts: [ARTIFACT] });
  assert.deepEqual(s.calls, []);
  assert.equal(readFileSync(jar, 'utf8'), BODY);
}));
