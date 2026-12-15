// Scheduled-workflow liveness guard (#3179).
//
// dependabot-auto-queue.yml declared an hourly `schedule:` that GitHub never
// fired: no `schedule` run appeared for hours, nothing went red, and the
// "missed trigger" safety net it existed for (#3089) was silently absent. A
// dead cron posts no check and leaves no failed run, so only an explicit
// comparison of "declared" against "observed" can catch it.
//
// For every workflow under .github/workflows that declares `schedule:`, this
// guard derives the cron's longest gap between two firings (its period) and
// fails when the newest `schedule` run is older than 2x that period. The clock
// starts no earlier than the last commit that touched the workflow file: a push
// that changes the file re-registers its schedule, and a newly added cron has
// had no chance to fire yet.
//
// Usage: GH_TOKEN=... REPO=owner/name node scripts/schedule-liveness.mjs
// Run daily by .github/workflows/workflow-startup-guard.yml.

import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const FIELDS = [
  [0, 59], // minute
  [0, 23], // hour
  [1, 31], // day of month
  [1, 12], // month
  [0, 7], // day of week (0 and 7 are Sunday)
];

/** Parses one cron field into a Set of allowed values; throws on bad syntax. */
function parseField(src, [lo, hi]) {
  const out = new Set();
  for (const part of src.split(",")) {
    const m = part.match(/^(\*|\d+(?:-\d+)?)(?:\/(\d+))?$/);
    if (!m) throw new Error(`unsupported cron field: ${src}`);
    let [from, to] = m[1] === "*" ? [lo, hi] : m[1].split("-").map(Number);
    if (to === undefined) to = m[2] ? hi : from;
    const step = m[2] ? Number(m[2]) : 1;
    if (from < lo || to > hi || from > to || step < 1) throw new Error(`cron field out of range: ${src}`);
    for (let v = from; v <= to; v += step) out.add(v);
  }
  return out;
}

/** Parses a 5-field cron expression into a matcher over a UTC Date. */
export function parseCron(expr) {
  const parts = expr.trim().split(/\s+/);
  if (parts.length !== 5) throw new Error(`cron must have 5 fields: ${expr}`);
  const [min, hour, dom, mon, dow] = parts.map((p, i) => parseField(p, FIELDS[i]));
  if (dow.has(7)) dow.add(0);
  // POSIX: when both day fields are restricted, either may match.
  const domStar = parts[2] === "*";
  const dowStar = parts[4] === "*";
  const dayMatch = (d) => {
    if (!mon.has(d.getUTCMonth() + 1)) return false;
    const a = dom.has(d.getUTCDate());
    const b = dow.has(d.getUTCDay());
    if (domStar || dowStar) return a && b;
    return a || b;
  };
  const matcher = (d) => min.has(d.getUTCMinutes()) && hour.has(d.getUTCHours()) && dayMatch(d);
  // Day-granular view for cronPeriodMs: the sorted minutes-of-day it fires at.
  matcher.dayMatch = dayMatch;
  matcher.minutesOfDay = [...hour].flatMap((h) => [...min].map((m) => h * 60 + m)).sort((x, y) => x - y);
  return matcher;
}

/**
 * The longest gap, in ms, between consecutive firings of `exprs` (one
 * workflow's crons together), measured between actual consecutive firings
 * over 2027-2035 (spans two leap days, so Feb-29-only crons get a real gap).
 * No wrap-around: the window is not a whole number of cron periods, so a
 * wrapped gap would be invented. Returns Infinity if it fires fewer than twice.
 */
export function cronPeriodMs(exprs) {
  const matchers = exprs.map(parseCron);
  const start = Date.UTC(2027, 0, 1);
  const minute = 60_000;
  const days = Math.round((Date.UTC(2036, 0, 1) - start) / 86_400_000);
  // Iterate days, not minutes (~3.3k steps instead of ~4.7M): the minute and
  // hour fields are day-independent, so each matching day contributes the
  // union of its matchers' minutes-of-day.
  let prev = null;
  let gap = 0;
  let count = 0;
  for (let day = 0; day < days; day++) {
    const d = new Date(start + day * 86_400_000);
    const mins = new Set();
    for (const m of matchers) if (m.dayMatch(d)) for (const x of m.minutesOfDay) mins.add(x);
    for (const x of [...mins].sort((a, b) => a - b)) {
      const t = day * 1440 + x;
      if (prev !== null) gap = Math.max(gap, t - prev);
      prev = t;
      count++;
    }
  }
  if (count < 2) return Infinity;
  return gap * minute;
}

/** The cron strings a workflow's `on.schedule` declares (string scan, no YAML dep). */
export function scheduleCrons(src) {
  const lines = src.split("\n");
  const start = lines.findIndex((l) => /^\s*schedule:\s*(#.*)?$/.test(l));
  if (start === -1) return [];
  const indent = lines[start].match(/^\s*/)[0].length;
  const out = [];
  for (const l of lines.slice(start + 1)) {
    if (/^\s*(#.*)?$/.test(l)) continue;
    if (l.match(/^\s*/)[0].length <= indent && !/^\s*-/.test(l)) break;
    const m = l.match(/cron:\s*["']([^"']+)["']/);
    if (m) out.push(m[1]);
    else if (!/^\s*-\s*$/.test(l)) break;
  }
  return out;
}

/** Every workflow file in `dir` that declares a schedule, with its crons. */
export function scheduledWorkflows(dir) {
  return readdirSync(dir)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((file) => ({ file, crons: scheduleCrons(readFileSync(new URL(file, dir), "utf8")) }))
    .filter((w) => w.crons.length > 0)
    .sort((a, b) => a.file.localeCompare(b.file));
}

/**
 * Decides one workflow's liveness. `lastRunAt` is the newest `schedule` run's
 * creation time (null if none); `changedAt` the last commit touching the file.
 * Returns null when live, else a reason string.
 */
export function staleReason({ file, crons }, { lastRunAt, changedAt, now }) {
  const period = cronPeriodMs(crons);
  const limit = 2 * period;
  const since = Math.max(lastRunAt ? Date.parse(lastRunAt) : -Infinity, Date.parse(changedAt));
  if (Number.isNaN(since)) return `${file}: cannot tell when it last ran or changed`;
  if (now - since <= limit) return null;
  const hours = (ms) => `${Math.round(ms / 3_600_000)}h`;
  return lastRunAt
    ? `${file} (${crons.join(", ")}): last schedule run ${lastRunAt}, ${hours(now - Date.parse(lastRunAt))} ago, exceeds 2x period (${hours(limit)})`
    : `${file} (${crons.join(", ")}): no schedule run since it last changed ${changedAt}, ${hours(now - since)} ago, exceeds 2x period (${hours(limit)})`;
}

async function api(path, token) {
  const res = await fetch(`https://api.github.com/${path}`, {
    headers: { authorization: `Bearer ${token}`, accept: "application/vnd.github+json" },
  });
  if (!res.ok) throw new Error(`GET ${path}: HTTP ${res.status}`);
  return res.json();
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { REPO, GH_TOKEN } = process.env;
  if (!REPO || !GH_TOKEN) throw new Error("REPO and GH_TOKEN must be set");
  const dir = new URL("../.github/workflows/", import.meta.url);
  const now = Date.now();
  const bad = [];
  for (const w of scheduledWorkflows(dir)) {
    const runs = await api(`repos/${REPO}/actions/workflows/${w.file}/runs?event=schedule&per_page=1`, GH_TOKEN);
    const commits = await api(`repos/${REPO}/commits?path=.github/workflows/${w.file}&per_page=1`, GH_TOKEN);
    const lastRunAt = runs.workflow_runs?.[0]?.created_at ?? null;
    const changedAt = commits[0]?.commit?.committer?.date;
    const reason = staleReason(w, { lastRunAt, changedAt, now });
    if (reason) bad.push(reason);
    else console.log(`ok ${w.file}: last schedule run ${lastRunAt ?? "none yet (recently changed)"}`);
  }
  for (const b of bad) console.log(`::error::${b}`);
  if (bad.length) process.exit(1);
}
