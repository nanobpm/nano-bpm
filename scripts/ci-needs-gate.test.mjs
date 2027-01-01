// Self-test for the fail-closed aggregate gate (#2422): `node --test scripts/ci-needs-gate.test.mjs`.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { gateFailures } from './ci-needs-gate.mjs';

const SCRIPT = join(dirname(fileURLToPath(import.meta.url)), 'ci-needs-gate.mjs');
const JOBS = ['a', 'b', 'c'];
const needs = (results) => JSON.stringify(Object.fromEntries(JOBS.map((j, i) => [j, { result: results[i], outputs: {} }])));
const cli = (env, args = JOBS) =>
  spawnSync(process.execPath, [SCRIPT, ...args], { env: { ...process.env, NEEDS: env }, encoding: 'utf8' }).status;

test('passes only when every named job succeeded', () => {
  assert.deepEqual(gateFailures(needs(['success', 'success', 'success']), JOBS), []);
  assert.equal(cli(needs(['success', 'success', 'success'])), 0);
});

test('rejects failure, cancelled and skipped in any position', () => {
  for (const bad of ['failure', 'cancelled', 'skipped', '', null, 'SUCCESS']) {
    for (let i = 0; i < JOBS.length; i++) {
      const r = ['success', 'success', 'success'];
      r[i] = bad;
      assert.equal(gateFailures(needs(r), JOBS).length, 1, `${bad} at ${i}`);
      assert.equal(cli(needs(r)), 1, `${bad} at ${i}`);
    }
  }
});

test('rejects missing jobs, malformed input and an empty job list', () => {
  assert.equal(cli(needs(['success', 'success', 'success']), [...JOBS, 'd']), 1);
  assert.equal(cli(JSON.stringify({ a: {}, b: { result: 'success' }, c: { result: 'success' } })), 1);
  assert.equal(cli(JSON.stringify({ a: 'success', b: { result: 'success' }, c: { result: 'success' } })), 1);
  for (const bad of ['', 'not json', 'null', '[]', '"success"']) assert.equal(cli(bad), 1, bad);
  assert.equal(cli(needs(['success', 'success', 'success']), []), 1);
  assert.equal(spawnSync(process.execPath, [SCRIPT, 'a'], { env: { PATH: process.env.PATH }, encoding: 'utf8' }).status, 1);
});

test('`job?` accepts skipped, and nothing else besides success (#4660)', () => {
  const args = ['a', 'b?', 'c?'];
  for (const ok of ['success', 'skipped']) assert.equal(cli(needs(['success', ok, ok]), args), 0, ok);
  for (const bad of ['failure', 'cancelled', '', null]) assert.equal(cli(needs(['success', 'skipped', bad]), args), 1, `${bad}`);
  assert.equal(cli(needs(['skipped', 'success', 'success']), args), 1, 'a plain name stays strict');
  assert.equal(cli(needs(['success', 'success', 'success']), [...args, 'd?']), 1, 'missing from needs');
});
