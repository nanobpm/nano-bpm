// Guard (#3749): the warm zeebe-traces job must not depend on a single live
// Maven Central fetch of Zeebe's bootstrap core extension.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { parse as parseYaml } from 'yaml';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const wf = parseYaml(readFileSync(join(root, '.github/workflows/zeebe-traces-cache.yml'), 'utf8'));
const job = wf.jobs.warm;

test('the cold Zeebe build sets Maven resolver HTTP retries', () => {
  const sh = readFileSync(join(root, 'formal/traces/capture.sh'), 'utf8');
  const opts = sh.match(/mvn_net_retry=\(([^)]*)\)/)?.[1] ?? '';
  assert.match(sh, /mvnw[^\n]*"\$\{mvn_net_retry\[@\]\}"[^\n]*install/);
  assert.match(opts, /-Daether\.connector\.http\.retryHandler\.count=[1-9]/);
  assert.match(opts, /-Dmaven\.wagon\.http\.retryHandler\.count=[1-9]/);
});

test('bootstrap extension cache is restored before the cold build, keyed independently of the pin', () => {
  const steps = job.steps;
  const restoreIdx = steps.findIndex((s) => s.id === 'bootstrap');
  const buildIdx = steps.findIndex((s) => /cold path/.test(s.name ?? ''));
  assert.ok(restoreIdx >= 0 && buildIdx > restoreIdx);
  const r = steps[restoreIdx];
  assert.match(r.uses, /^actions\/cache\/restore@/);
  // The whole extension closure, not just the plugin's own group: its Maven
  // SCM, Plexus and commons deps and parent POMs live outside com/soebes.
  for (const g of ['com/soebes', 'org/apache/maven', 'org/apache/apache', 'org/apache/commons', 'commons-lang', 'org/codehaus/plexus']) {
    assert.ok(r.with.path.split('\n').some((l) => l.trim() === `~/.m2/repository/${g}`), `bootstrap cache misses ${g}`);
  }
  assert.doesNotMatch(r.with.key, /zeebe-pin|hashFiles/);
  const save = steps.find((s) => /actions\/cache\/save@/.test(s.uses ?? '') && s.with?.key === r.with.key);
  assert.ok(save, 'bootstrap cache must be saved under the same key');
  assert.equal(save.with.path, r.with.path, 'save and restore must cover the same closure');
  assert.match(save.if, /refs\/heads\/main/);
  // Seeded on a full-cache hit too: neither step may be gated on the pin cache.
  assert.doesNotMatch(r.if ?? '', /steps\.restore\./);
  assert.doesNotMatch(save.if, /steps\.restore\./);
});

test('CI runs this guard', () => {
  const ci = readFileSync(join(root, '.github/workflows/ci.yml'), 'utf8');
  assert.match(ci, /run: node --test scripts\/zeebe-traces-bootstrap\.test\.mjs/);
  assert.match(ci, /- 'scripts\/zeebe-traces-bootstrap\.test\.mjs'/);
});
