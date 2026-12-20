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
  // The closure lives in its own local repository, derived by Maven from the
  // pinned extensions.xml, never a hand-listed set of ~/.m2 groups (#3758).
  assert.equal(r.with.path, '~/.cache/nano-zeebe-maven-bootstrap');
  assert.doesNotMatch(r.with.path, /\.m2\/repository/);
  const installIdx = steps.findIndex((s) => /maven-bootstrap\.sh install ~\/\.cache\/nano-zeebe-maven-bootstrap/.test(s.run ?? ''));
  assert.ok(installIdx > restoreIdx && installIdx < buildIdx, 'closure must be installed before the cold build');
  assert.match(steps[installIdx].if, /steps\.bootstrap\.outputs\.cache-hit == 'true'/);
  assert.doesNotMatch(r.with.key, /zeebe-pin|hashFiles/);
  const save = steps.find((s) => /actions\/cache\/save@/.test(s.uses ?? '') && s.with?.key === r.with.key);
  assert.ok(save, 'bootstrap cache must be saved under the same key');
  assert.equal(save.with.path, r.with.path, 'save and restore must cover the same closure');
  assert.match(save.if, /refs\/heads\/main/);
  // Seeded then verified offline (completeness proof) before the save.
  const saveIdx = steps.indexOf(save);
  const seed = steps.findIndex((s) => /maven-bootstrap\.sh seed ~\/\.cache\/nano-zeebe-maven-bootstrap\n[^\n]*maven-bootstrap\.sh verify ~\/\.cache\/nano-zeebe-maven-bootstrap/.test(s.run ?? ''));
  assert.ok(seed > buildIdx && seed < saveIdx, 'closure must be seeded and verified offline before it is saved');
  assert.equal(steps[seed].if, save.if);
  // Seeded on a full-cache hit too: neither step may be gated on the pin cache.
  assert.doesNotMatch(r.if ?? '', /steps\.restore\./);
  assert.doesNotMatch(save.if, /steps\.restore\./);
});

test('CI runs this guard', () => {
  const ci = readFileSync(join(root, '.github/workflows/ci.yml'), 'utf8');
  assert.match(ci, /run: node --test scripts\/zeebe-traces-bootstrap\.test\.mjs/);
  assert.match(ci, /- 'scripts\/zeebe-traces-bootstrap\.test\.mjs'/);
});

test('maven-bootstrap.sh derives the closure and verifies it offline', () => {
  const sh = readFileSync(join(root, 'formal/traces/maven-bootstrap.sh'), 'utf8');
  assert.match(sh, /cp "\$src\/\.mvn\/extensions\.xml"/);
  assert.match(sh, /verify\)\n[^\n]*mvnw[^\n]* -o -Dmaven\.repo\.local="\$dir" validate/);
});
