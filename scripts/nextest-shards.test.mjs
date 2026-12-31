// Every server test runs in exactly one `server (test)` shard (#4882).
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { readMergeGates } from './merge-gates.mjs';
import { shardProblems } from './nextest-shards.mjs';

const script = fileURLToPath(new URL('./nextest-shards.mjs', import.meta.url));
const { jobs } = readMergeGates().workflow;

/** A nextest JSON list of `tests` where only `own` run (`#` marks an ignored test). */
const list = (tests, own) => ({
  'rust-suites': {
    'demo::a_e2e': {
      status: 'listed',
      testcases: Object.fromEntries(
        tests.map((t) => [
          t,
          {
            'filter-match': own.includes(t)
              ? { status: 'matches' }
              : { status: 'mismatch', reason: t.startsWith('#') ? 'ignored' : 'partition' },
          },
        ]),
      ),
    },
  },
});
const ALL = ['t1', 't2', 't3', '#slow'];

test('shards that run every test once pass; ignored tests are not expected to run', () => {
  assert.deepEqual(shardProblems({ s1: list(ALL, ['t1', 't3']), s2: list(ALL, ['t2']) }), []);
});

test('a test in no shard or in two shards fails', () => {
  assert.deepEqual(shardProblems({ s1: list(ALL, ['t1']), s2: list(ALL, ['t2']) }), ['demo::a_e2e t3: runs in no shard']);
  assert.deepEqual(shardProblems({ s1: list(ALL, ['t1', 't3']), s2: list(ALL, ['t2', 't3']) }), [
    'demo::a_e2e t3: runs in s1, s2',
  ]);
  // A missing shard list leaves its tests in no shard.
  assert.equal(shardProblems({ s1: list(ALL, ['t1', 't3']) }).length, 1);
});

test('shards with different full lists fail', () => {
  assert.deepEqual(shardProblems({ s1: list(ALL, ['t1', 't3']), s2: list(['t1', 't2'], ['t2']) }), [
    'demo::a_e2e t3: missing from the full list of s2',
  ]);
});

test('nothing to compare fails closed', () => {
  assert.equal(shardProblems({}).length, 1);
  assert.equal(shardProblems({ s1: list([], []) }).length, 1);
  assert.throws(() => shardProblems({ s1: {} }), /not a nextest JSON/);
  assert.throws(() => shardProblems({ s1: { 'rust-suites': { b: { status: 'skipped', testcases: {} } } } }), /not listed/);
});

test('the command reads a directory of lists and sets the exit status', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nextest-shards-'));
  try {
    const run = () => spawnSync('node', [script, dir], { encoding: 'utf8' });
    assert.equal(run().status, 1, 'no lists');
    writeFileSync(join(dir, 's1.json'), JSON.stringify(list(ALL, ['t1', 't3'])));
    assert.equal(run().status, 1, 'a shard is missing');
    writeFileSync(join(dir, 's2.json'), JSON.stringify(list(ALL, ['t2'])));
    const ok = run();
    assert.equal(ok.status, 0, ok.stderr);
    assert.match(ok.stdout, /s1\.json: 2 of 3 tests/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('ci.yml: the shard matrix covers the partition, and each shard lists what it runs', () => {
  const { strategy, steps } = jobs['server-test'];
  const { shard } = strategy.matrix;
  assert.ok(shard.length >= 2, 'at least two shards');
  assert.deepEqual(Object.keys(strategy.matrix), ['shard']);
  assert.deepEqual(shard, shard.map((_, i) => i + 1));
  assert.equal(strategy['fail-fast'], false);

  const step = steps.find((s) => s.name === 'Test');
  assert.equal(step.env.PARTITION, 'slice:${{ matrix.shard }}/${{ strategy.job-total }}');
  assert.ok(step['timeout-minutes'] <= 40, 'split the tests further instead of raising the limit');
  const args = (cmd) => step.run.match(new RegExp(`cargo nextest ${cmd} (--archive-file .*? --partition "\\$PARTITION")`))?.[1];
  assert.ok(args('run'), 'the run is partitioned');
  assert.equal(args('list'), args('run'), 'the list has the arguments of the run');

  // Artifact names are unique per shard, or one shard's upload fails.
  const uploads = steps.filter((s) => /upload-artifact/.test(s.uses ?? ''));
  assert.equal(uploads.length, 2);
  for (const u of uploads) assert.match(u.with.name, /-\$\{\{ matrix\.shard \}\}$/);
});

test('ci.yml: the required server gate compares the shard lists', () => {
  const { steps } = jobs.server;
  const at = steps.findIndex((s) => /nextest-shards\.mjs/.test(s.run ?? ''));
  assert.ok(at > 0);
  assert.match(steps[at - 1].uses, /download-artifact/);
  const upload = jobs['server-test'].steps.find((s) => /shard-list/.test(s.with?.name ?? ''));
  assert.equal(steps[at - 1].with.pattern, upload.with.name.replace('${{ matrix.shard }}', '*'));
  for (const s of steps.slice(at - 1, at + 1)) {
    assert.equal(s.if, undefined);
    assert.equal(s['continue-on-error'], undefined);
  }
});
