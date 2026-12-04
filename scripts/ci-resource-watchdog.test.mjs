// Guards scripts/ci-resource-watchdog.mjs (issue #2425): a server Test step that
// starves the hosted runner must fail with a logged diagnostic instead of losing
// the runner with no log.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  RUN_MARKER,
  WATCHDOG_EXIT,
  breach,
  descendantPids,
  environHasMarker,
  parseArgs,
  parseMeminfo,
  runDiagnostic,
  sample,
} from './ci-resource-watchdog.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const script = join(here, 'ci-resource-watchdog.mjs');
const linux = process.platform === 'linux';

test('parseArgs splits options from the command', () => {
  const { opts, command } = parseArgs(['--min-mem-mb', '512', '--', 'cargo', 'nextest', 'run']);
  assert.equal(opts.minMemMb, 512);
  assert.deepEqual(command, ['cargo', 'nextest', 'run']);
  assert.throws(() => parseArgs(['cargo']));
  assert.throws(() => parseArgs(['--bogus', '1', '--', 'x']));
  assert.throws(() => parseArgs(['--min-mem-mb', 'x', '--', 'x']));
});

test('parseMeminfo reads MemAvailable and swap usage', () => {
  const m = parseMeminfo(
    'MemTotal: 16000000 kB\nMemAvailable: 2097152 kB\nSwapTotal: 4194304 kB\nSwapFree: 3145728 kB\n',
  );
  assert.deepEqual(m, { availMb: 2048, swapUsedMb: 1024 });
});

test('breach names each exhausted resource', () => {
  const opts = { minMemMb: 1000, minDiskMb: 1000, maxTasks: 100 };
  const ok = { availMb: 5000, diskMb: 5000, tmpDiskMb: 5000, threads: 10 };
  assert.equal(breach(ok, opts), null);
  assert.match(breach({ ...ok, availMb: 10 }, opts), /MemAvailable/);
  assert.match(breach({ ...ok, tmpDiskMb: 10 }, opts), /free disk/);
  assert.match(breach({ ...ok, threads: 101 }, opts), /threads/);
});

test('sample reads live host state', { skip: !linux }, () => {
  const s = sample();
  assert.ok(s.availMb > 0 && s.procs > 0 && s.threads >= s.procs);
});

test('passes the command exit status through', { skip: !linux }, () => {
  const r = spawnSync('node', [script, '--', 'sh', '-c', 'exit 7'], { encoding: 'utf8' });
  assert.equal(r.status, 7, r.stderr);
});

test('kills the whole command process group on a breach and dumps diagnostics', { skip: !linux }, () => {
  // A floor no host can meet forces a breach on the first sample. The command
  // spawns a grandchild that would outlive a plain child kill.
  const r = spawnSync(
    'node',
    [script, '--min-mem-mb', '1000000000', '--interval', '0.2', '--', 'sh', '-c', 'sleep 60 & echo $! ; wait'],
    { encoding: 'utf8', timeout: 20000 },
  );
  assert.equal(r.status, WATCHDOG_EXIT, r.stderr);
  assert.match(r.stderr, /BREACH: MemAvailable/);
  assert.match(r.stderr, /top processes by RSS/);
  const grandchild = Number(r.stdout.trim());
  assert.ok(grandchild > 0);
  // SIGKILL delivery and reaping are asynchronous: poll (bounded) until the
  // pid is gone or a zombie, instead of a single racy probe.
  const gone = () => {
    try {
      const stat = readFileSync(`/proc/${grandchild}/stat`, 'utf8');
      return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) === 'Z';
    } catch {
      return true;
    }
  };
  const deadline = Date.now() + 10000;
  while (!gone() && Date.now() < deadline) {
    spawnSync('sleep', ['0.05']);
  }
  assert.equal(gone(), true, 'the grandchild must be killed with the process group');
});

test('descendantPids walks the tree across process groups', () => {
  const table = [[1, 0], [10, 1], [11, 10], [12, 11], [13, 10], [20, 1]];
  assert.deepEqual(descendantPids(table, 10).sort(), [11, 12, 13]);
  assert.deepEqual(descendantPids(table, 99), []);
});

test('kills a grandchild in a separate process group on a breach', { skip: !linux }, () => {
  // `setsid` moves the grandchild into its own session/group, as the suite
  // servers do with process_group(0); a group kill alone would miss it. The
  // `--interval 1.5` guards the race: the first breach sample comes 1.5s after
  // start, by which time the grandchild has surely moved into its new group.
  const r = spawnSync(
    'node',
    [script, '--min-mem-mb', '1000000000', '--interval', '1.5', '--', 'sh', '-c',
      'setsid sh -c \'echo $$; exec sleep 60\' & wait'],
    { encoding: 'utf8', timeout: 20000 },
  );
  assert.equal(r.status, WATCHDOG_EXIT, r.stderr);
  const pid = Number(r.stdout.trim());
  assert.ok(pid > 0, r.stdout);
  const gone = () => {
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
      return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) === 'Z';
    } catch {
      return true;
    }
  };
  const deadline = Date.now() + 10000;
  while (!gone() && Date.now() < deadline) {
    spawnSync('sleep', ['0.05']);
  }
  assert.equal(gone(), true, 'a separate-group descendant must be killed too');
});

test('environHasMarker matches only the exact run token', () => {
  const env = `PATH=/bin\0${RUN_MARKER}=abc\0HOME=/x\0`;
  assert.equal(environHasMarker(env, 'abc'), true);
  assert.equal(environHasMarker(env, 'ab'), false);
  assert.equal(environHasMarker(`${RUN_MARKER}=abcd\0`, 'abc'), false);
  assert.equal(environHasMarker('', 'abc'), false);
});

test('kills a separate-group descendant whose launcher already exited', { skip: !linux }, () => {
  // The `( … & )` subshell launcher exits at once, so the setsid'd server is
  // reparented away from the command's tree before the breach; a PPID walk
  // cannot reach it, the run marker in its environment can.
  const r = spawnSync(
    'node',
    [script, '--min-mem-mb', '1000000000', '--interval', '1.5', '--', 'sh', '-c',
      '(setsid sh -c \'echo $$; exec sleep 60\' &); exec sleep 60'],
    { encoding: 'utf8', timeout: 20000 },
  );
  assert.equal(r.status, WATCHDOG_EXIT, r.stderr);
  const pid = Number(r.stdout.trim());
  assert.ok(pid > 0, r.stdout);
  const gone = () => {
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
      return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) === 'Z';
    } catch {
      return true;
    }
  };
  const deadline = Date.now() + 10000;
  while (!gone() && Date.now() < deadline) {
    spawnSync('sleep', ['0.05']);
  }
  const alive = !gone();
  if (alive) spawnSync('kill', ['-9', String(pid)]);
  assert.equal(alive, false, 'a reparented descendant must be killed too');
});

for (const [sig, signo] of [['TERM', 15], ['INT', 2], ['HUP', 1]]) test(`cleans up a separate-group descendant when the watchdog is cancelled by SIG${sig}`, { skip: !linux }, () => {
  // SIGTERM to the watchdog reaches only the command's own process group; the
  // setsid'd server would outlive the command and the watchdog unless the
  // token-aware sweep runs before exit. The command's status is preserved.
  const r = spawnSync(
    'bash',
    ['-c', `node '${script}' -- sh -c '(setsid sh -c "echo \\$\\$; exec sleep 60" &); exec sleep 60' & w=$!; sleep 1.5; kill -${sig} $w; wait $w; echo "status=$?"`],
    { encoding: 'utf8', timeout: 20000 },
  );
  const [pidLine, statusLine] = r.stdout.trim().split('\n');
  const pid = Number(pidLine);
  assert.ok(pid > 0, r.stdout + r.stderr);
  assert.equal(statusLine, `status=${128 + signo}`, r.stderr);
  const gone = () => {
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
      return stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) === 'Z';
    } catch {
      return true;
    }
  };
  const deadline = Date.now() + 5000;
  while (!gone() && Date.now() < deadline) {
    spawnSync('sleep', ['0.05']);
  }
  const alive = !gone();
  if (alive) spawnSync('kill', ['-9', String(pid)]);
  assert.equal(alive, false, 'a cancelled run must not leak separate-group descendants');
});

test('escalates to SIGKILL when a cancelled command ignores SIGTERM', { skip: !linux }, () => {
  // A command that traps SIGTERM never exits, so without a bounded grace the
  // watchdog (and the setsid'd worker) would outlive the cancelled job.
  const r = spawnSync(
    'bash',
    ['-c', `node '${script}' --kill-grace 1 -- sh -c 'trap "" TERM; (setsid sh -c "trap \\"\\" TERM; echo \\$\\$; exec sleep 60" &); while :; do sleep 0.1; done' & w=$!; sleep 1.5; kill -TERM $w; wait $w; echo "status=$?"`],
    { encoding: 'utf8', timeout: 20000 },
  );
  assert.equal(r.error, undefined, 'the watchdog must exit after the grace period');
  const [pidLine, statusLine] = r.stdout.trim().split('\n');
  const pid = Number(pidLine);
  assert.ok(pid > 0, r.stdout + r.stderr);
  assert.equal(statusLine, 'status=137', r.stderr);
  assert.match(r.stderr, /ignored SIGTERM/);
  let alive = true;
  const deadline = Date.now() + 5000;
  while (alive && Date.now() < deadline) {
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8');
      alive = stat.slice(stat.lastIndexOf(')') + 2, stat.lastIndexOf(')') + 3) !== 'Z';
    } catch {
      alive = false;
    }
    if (alive) spawnSync('sleep', ['0.05']);
  }
  if (alive) spawnSync('kill', ['-9', String(pid)]);
  assert.equal(alive, false, 'a SIGTERM-ignoring run must not leak workers');
});

test('runs main() from a spaced checkout path (no fail-open entry guard)', { skip: !linux }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'wd spaced %20 '));
  try {
    const copy = join(dir, 'ci-resource-watchdog.mjs');
    copyFileSync(script, copy);
    const r = spawnSync('node', [copy, '--', 'sh', '-c', 'exit 7'], { encoding: 'utf8' });
    assert.equal(r.status, 7, r.stderr);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('exits 127 when the command cannot be spawned', { skip: !linux }, () => {
  const r = spawnSync('node', [script, '--', 'definitely-not-a-command-xyz'], { encoding: 'utf8' });
  assert.equal(r.status, 127, r.stderr);
  assert.match(r.stderr, /failed to start/);
});

test('reports 128+signo when the command dies by signal', { skip: !linux }, () => {
  const r = spawnSync('node', [script, '--', 'sh', '-c', 'kill -TERM $$'], { encoding: 'utf8' });
  assert.equal(r.status, 143, r.stderr);
});

test('the server Test step runs nextest under the watchdog', () => {
  const ci = readFileSync(join(here, '..', '.github', 'workflows', 'ci.yml'), 'utf8');
  // Bound the search to the `server-test` job: from its key to the next top-level job key.
  const start = ci.indexOf('\n  server-test:\n');
  assert.notEqual(start, -1, 'ci.yml must define a server-test job');
  const rest = ci.slice(start + 1);
  const next = rest.slice(1).search(/\n  [A-Za-z0-9_-]+:\n/);
  const job = next === -1 ? rest : rest.slice(0, next + 1);
  const at = job.indexOf('- name: Test');
  assert.notEqual(at, -1, 'server-test job must have a Test step');
  const step = job.slice(at);
  assert.match(step, /node \.\.\/scripts\/ci-resource-watchdog\.mjs[^\n]*-- cargo nextest run/);
  assert.match(ci, /node --test scripts\/ci-resource-watchdog\.test\.mjs/);
});

test('a stalled diagnostic is bounded and cannot block cleanup', () => {
  const t0 = Date.now();
  const out = runDiagnostic('sleep', ['30'], 200);
  assert.ok(Date.now() - t0 < 5000, 'diagnostic must be killed at its timeout');
  assert.match(out, /timed out after 200 ms/);
});

test('a missing diagnostic binary is reported, not thrown', () => {
  assert.match(runDiagnostic('definitely-not-a-binary-2425', []), /\[definitely-not-a-binary-2425 /);
});
