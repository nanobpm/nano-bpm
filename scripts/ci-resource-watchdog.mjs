#!/usr/bin/env node
// Runs a command under a host-resource watchdog (issue #2425).
//
// `server (clippy + test)` runs were lost with "The hosted runner lost
// communication with the server" during the Test step and left NO log: the
// runner was starved (memory, disk, process table) rather than a test failing,
// and a per-test nextest timeout cannot see that. This wrapper turns that
// failure mode into a named, logged failure:
//
// * every `--heartbeat` seconds it prints one line of host state
//   (MemAvailable, swap used, free disk on the work dir and on the temp dir,
//   process and thread counts), so a creeping exhaustion is visible in the log;
// * when a floor is breached (MemAvailable, free disk, or a ceiling on the
//   process/thread count) it prints a diagnostic dump — the top processes by
//   RSS with their command lines, `df`, `free` — then kills the command's whole
//   process tree (every descendant, across process groups) and exits 125, while the runner is still alive to upload the
//   log.
//
// Usage:
//   node scripts/ci-resource-watchdog.mjs [--min-mem-mb N] [--min-disk-mb N]
//     [--max-tasks N] [--interval S] [--heartbeat S] [--kill-grace S]
//     -- <command> [args...]
//
// On cancel (SIGINT/SIGTERM/SIGHUP) the signal is forwarded to the command; if
// it is still running after --kill-grace seconds (default 10), or a second
// signal arrives, the whole run's process tree is swept with SIGKILL.
//
// Exit status: the command's own status, or 125 when the watchdog killed it.
// Linux only (reads /proc).

import { spawn, spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { readFileSync, readdirSync, realpathSync, statfsSync } from 'node:fs';
import { constants as osConstants, tmpdir } from 'node:os';
import { pathToFileURL } from 'node:url';

export const CANCEL_SIGNALS = ['SIGINT', 'SIGTERM', 'SIGHUP'];
export const WATCHDOG_EXIT = 125;

export const DEFAULTS = Object.freeze({
  minMemMb: 1024,
  minDiskMb: 2048,
  maxTasks: 20000,
  interval: 2,
  heartbeat: 30,
  killGrace: 10,
});

export function parseArgs(argv) {
  const opts = { ...DEFAULTS };
  const flags = {
    '--min-mem-mb': 'minMemMb',
    '--min-disk-mb': 'minDiskMb',
    '--max-tasks': 'maxTasks',
    '--interval': 'interval',
    '--heartbeat': 'heartbeat',
    '--kill-grace': 'killGrace',
  };
  let i = 0;
  while (i < argv.length && argv[i] !== '--') {
    const key = flags[argv[i]];
    const value = Number(argv[i + 1]);
    if (!key || !Number.isFinite(value) || value <= 0) {
      throw new Error(`invalid watchdog option: ${argv[i]} ${argv[i + 1] ?? ''}`);
    }
    opts[key] = value;
    i += 2;
  }
  const command = argv.slice(i + 1);
  if (argv[i] !== '--' || command.length === 0) {
    throw new Error('usage: ci-resource-watchdog.mjs [options] -- <command> [args...]');
  }
  return { opts, command };
}

/** Parses /proc/meminfo text into MB values. */
export function parseMeminfo(text) {
  const kb = (name) => {
    const m = text.match(new RegExp(`^${name}:\\s+(\\d+)`, 'm'));
    return m ? Number(m[1]) : 0;
  };
  return {
    availMb: Math.floor(kb('MemAvailable') / 1024),
    swapUsedMb: Math.floor((kb('SwapTotal') - kb('SwapFree')) / 1024),
  };
}

function freeDiskMb(path) {
  try {
    const s = statfsSync(path);
    return Math.floor((s.bavail * s.bsize) / (1024 * 1024));
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

/** Counts processes and threads (tasks) on the host from /proc. */
function taskCounts() {
  let procs = 0;
  let threads = 0;
  for (const name of readdirSync('/proc')) {
    if (!/^\d+$/.test(name)) continue;
    procs += 1;
    try {
      const status = readFileSync(`/proc/${name}/status`, 'utf8');
      const m = status.match(/^Threads:\s+(\d+)/m);
      threads += m ? Number(m[1]) : 1;
    } catch {
      // The process exited between readdir and read.
    }
  }
  return { procs, threads };
}

export function sample(workDir = process.cwd()) {
  const mem = parseMeminfo(readFileSync('/proc/meminfo', 'utf8'));
  return {
    ...mem,
    diskMb: freeDiskMb(workDir),
    tmpDiskMb: freeDiskMb(tmpdir()),
    ...taskCounts(),
  };
}

/** Returns the breached floor as a message, or null when the host is healthy. */
export function breach(s, opts) {
  if (s.availMb < opts.minMemMb) {
    return `MemAvailable ${s.availMb} MB < ${opts.minMemMb} MB`;
  }
  const disk = Math.min(s.diskMb, s.tmpDiskMb);
  if (disk < opts.minDiskMb) {
    return `free disk ${disk} MB < ${opts.minDiskMb} MB`;
  }
  if (s.threads > opts.maxTasks) {
    return `${s.threads} host threads > ${opts.maxTasks}`;
  }
  return null;
}

export function formatSample(s) {
  return (
    `mem_avail=${s.availMb}MB swap_used=${s.swapUsedMb}MB disk_free=${s.diskMb}MB ` +
    `tmp_free=${s.tmpDiskMb}MB procs=${s.procs} threads=${s.threads}`
  );
}

/** Upper bound for each diagnostic subprocess, so a stalled `df` (hung NFS
 * mount) or `ps` can never delay killing the offending command (#2425). */
export const DIAGNOSTIC_TIMEOUT_MS = 5000;

/** Runs one diagnostic command, bounded by `timeoutMs` and SIGKILLed when it
 * overruns. Never throws: a timeout or spawn failure is reported inline. */
export function runDiagnostic(cmd, args, timeoutMs = DIAGNOSTIC_TIMEOUT_MS) {
  const r = spawnSync(cmd, args, { encoding: 'utf8', timeout: timeoutMs, killSignal: 'SIGKILL' });
  let out = (r.stdout || '') + (r.stderr || '');
  if (r.error) {
    const why = r.error.code === 'ETIMEDOUT' ? `timed out after ${timeoutMs} ms` : r.error.message;
    out += `[${cmd} ${why}]\n`;
  }
  return out;
}

function dump() {
  const run = (cmd, args) => runDiagnostic(cmd, args);
  const ps = run('ps', ['-eo', 'pid,ppid,pgid,etimes,rss,nlwp,pcpu,args', '--sort=-rss']);
  return [
    '--- top processes by RSS ---',
    ps.split('\n').slice(0, 30).map((l) => l.slice(0, 300)).join('\n'),
    '--- top processes by thread count ---',
    run('ps', ['-eo', 'pid,nlwp,rss,args', '--sort=-nlwp'])
      .split('\n')
      .slice(0, 10)
      .map((l) => l.slice(0, 300))
      .join('\n'),
    '--- df -h ---',
    run('df', ['-h']),
    '--- free -m ---',
    run('free', ['-m']),
  ].join('\n');
}

/** Every descendant pid of `root` (excluding root) in a `[pid, ppid]` process
 * table, regardless of process group or session — suite servers call
 * `process_group(0)`, so a group kill alone misses them (#2425). */
export function descendantPids(table, root) {
  const children = new Map();
  for (const [pid, ppid] of table) {
    if (!children.has(ppid)) children.set(ppid, []);
    children.get(ppid).push(pid);
  }
  const out = [];
  const seen = new Set([root]);
  const queue = [root];
  while (queue.length > 0) {
    const kids = children.get(queue.shift()) ?? [];
    for (const k of kids) {
      if (seen.has(k)) continue;
      seen.add(k);
      out.push(k);
      queue.push(k);
    }
  }
  return out;
}

/** Reads the live `[pid, ppid]` table from /proc. */
function processTable() {
  const table = [];
  for (const name of readdirSync('/proc')) {
    if (!/^\d+$/.test(name)) continue;
    try {
      const stat = readFileSync(`/proc/${name}/stat`, 'utf8');
      const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
      table.push([Number(name), Number(fields[1])]);
    } catch {
      // Exited between readdir and read.
    }
  }
  return table;
}

/** Environment variable carrying a per-run token. Every process the command
 * starts inherits it, and `/proc/<pid>/environ` keeps it after the process is
 * reparented (its launcher exited), which a PPID walk cannot follow (#2425). */
export const RUN_MARKER = 'NANO_CI_WATCHDOG_RUN';

/** True when a raw `/proc/<pid>/environ` buffer carries `RUN_MARKER=token`. */
export function environHasMarker(environ, token) {
  const want = `${RUN_MARKER}=${token}`;
  return environ.split('\0').includes(want);
}

/** Pids (other than this process) whose environment carries the run token. */
function markedPids(token) {
  const out = [];
  for (const name of readdirSync('/proc')) {
    if (!/^\d+$/.test(name) || Number(name) === process.pid) continue;
    try {
      if (environHasMarker(readFileSync(`/proc/${name}/environ`, 'latin1'), token)) {
        out.push(Number(name));
      }
    } catch {
      // Exited, or not ours to read.
    }
  }
  return out;
}

function signal(pid, sig) {
  try {
    process.kill(pid, sig);
  } catch {
    // Already gone.
  }
}

/** Kills `root` and every run-owned process across process groups: its
 * descendants by PPID, plus any process carrying the run `token` in its
 * environment (descendants already reparented away). Everything is frozen with
 * SIGSTOP first (until no new victim appears), so nothing forks or gets
 * reparented away from us before the SIGKILL sweep. */
export function killTree(root, token) {
  const victims = new Set([root]);
  signal(root, 'SIGSTOP');
  for (let round = 0; round < 50; round += 1) {
    const before = victims.size;
    if (token) for (const pid of markedPids(token)) victims.add(pid);
    // One /proc snapshot per round, shared by every victim walk: rereading
    // the table per victim makes cleanup quadratic in run size.
    const table = processTable();
    for (const pid of victims) {
      for (const d of descendantPids(table, pid)) victims.add(d);
    }
    for (const pid of victims) signal(pid, 'SIGSTOP');
    if (victims.size === before) break;
  }
  signal(-root, 'SIGKILL');
  for (const pid of victims) signal(pid, 'SIGKILL');
}

/** Kills every process still carrying the run `token` (and its descendants),
 * after the command itself has exited. */
export function sweepRun(token) {
  const [first] = markedPids(token);
  if (first !== undefined) killTree(first, token);
}

function main() {
  const { opts, command } = parseArgs(process.argv.slice(2));
  const log = (m) => console.error(`[resource-watchdog] ${m}`);
  const token = `${process.pid}-${randomBytes(8).toString('hex')}`;
  const child = spawn(command[0], command.slice(1), {
    stdio: 'inherit',
    detached: true,
    env: { ...process.env, [RUN_MARKER]: token },
  });
  let killed = false;
  let last = 0;
  const tick = setInterval(() => {
    const s = sample();
    const why = breach(s, opts);
    const now = Date.now();
    if (why) {
      clearInterval(tick);
      killed = true;
      log(`BREACH: ${why} — killing \`${command.join(' ')}\``);
      log(formatSample(s));
      console.error(dump());
      killTree(child.pid, token);
      return;
    }
    if (now - last >= opts.heartbeat * 1000) {
      last = now;
      log(formatSample(s));
    }
  }, opts.interval * 1000);
  let cancelled = false;
  let grace = null;
  const forward = (sig) => {
    cancelled = true;
    signal(-child.pid, sig);
    // A command that ignores or hangs on the forwarded signal would never
    // exit, so the sweep below would never run and the watchdog (plus every
    // separate-group worker) would linger. Escalate to a full SIGKILL sweep
    // after a bounded grace period, or at once on a repeated signal (#2425).
    if (grace) {
      clearTimeout(grace);
      killTree(child.pid, token);
      return;
    }
    grace = setTimeout(() => {
      log(`command ignored ${sig} for ${opts.killGrace}s — killing run`);
      killTree(child.pid, token);
    }, opts.killGrace * 1000);
  };
  // One list for every cancellation signal the header documents: a signal
  // without a handler kills only the wrapper and orphans the command (#2425).
  for (const sig of CANCEL_SIGNALS) process.on(sig, () => forward(sig));
  child.on('error', (err) => {
    clearInterval(tick);
    log(`failed to start \`${command.join(' ')}\`: ${err.message}`);
    process.exit(127);
  });
  child.on('exit', (code, signal) => {
    clearInterval(tick);
    if (grace) clearTimeout(grace);
    if (killed) {
      process.exit(WATCHDOG_EXIT);
    }
    if (cancelled) {
      // The forwarded signal reached only the command's process group; sweep
      // every run-owned process (separate groups, reparented) before exiting
      // so a cancelled run leaks nothing (#2425).
      sweepRun(token);
    }
    log(`final: ${formatSample(sample())}`);
    process.exit(code ?? (signal ? 128 + (osConstants.signals[signal] ?? 0) : 1));
  });
}

/** True when this module is the process entry point. Resolves symlinks and
 * URL-escapes the path, so a spaced or `%` checkout path still runs main()
 * instead of silently exiting 0 (fail-open). */
export function isEntryPoint(argv1, moduleUrl = import.meta.url) {
  if (!argv1) return false;
  try {
    return pathToFileURL(realpathSync(argv1)).href === moduleUrl;
  } catch {
    return false;
  }
}

if (isEntryPoint(process.argv[1])) {
  main();
}
