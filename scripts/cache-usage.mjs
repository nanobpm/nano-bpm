#!/usr/bin/env node
// Reports the repo's Actions cache use and warns above a threshold (#3087).
//
// GitHub evicts the least recently used cache entries once a repo passes its
// cache limit (10 GB by default), which is how main's small dependency caches
// got evicted and required jobs hit Maven Central 429s. This emits a
// `::warning::` annotation when use exceeds --warn-pct (default 80) of
// --limit-gb (default 10), plus a job-summary line. Report-only: it never fails
// the job on high usage, only on an unreadable API.
//
// Usage: node scripts/cache-usage.mjs --repo OWNER/NAME [--limit-gb 10] [--warn-pct 80]
import { execFileSync } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const GB = 1024 ** 3;

/** Pure: the report for a usage object from `GET /repos/{repo}/actions/cache/usage`. */
export function assess(usage, { limitGb = 10, warnPct = 80 } = {}) {
  const bytes = Number(usage?.active_caches_size_in_bytes);
  const count = Number(usage?.active_caches_count);
  if (!Number.isFinite(bytes) || bytes < 0) throw new Error('cache usage: missing active_caches_size_in_bytes');
  const pct = (bytes / (limitGb * GB)) * 100;
  const line = `Actions cache: ${(bytes / GB).toFixed(2)} GB of ${limitGb} GB (${pct.toFixed(0)}%) in ${Number.isFinite(count) ? count : '?'} entries`;
  return { pct, over: pct > warnPct, line };
}

function arg(argv, name, dflt) {
  const i = argv.indexOf(`--${name}`);
  return i >= 0 && i + 1 < argv.length ? argv[i + 1] : dflt;
}

function main(argv) {
  const repo = arg(argv, 'repo');
  if (!repo) { console.error('usage: cache-usage.mjs --repo OWNER/NAME [--limit-gb 10] [--warn-pct 80]'); process.exit(2); }
  const limitGb = Number(arg(argv, 'limit-gb', '10'));
  const warnPct = Number(arg(argv, 'warn-pct', '80'));
  const usage = JSON.parse(execFileSync('gh', ['api', `repos/${repo}/actions/cache/usage`], { encoding: 'utf8' }));
  const r = assess(usage, { limitGb, warnPct });
  console.log(r.line);
  if (r.over) {
    console.log(`::warning title=Actions cache above ${warnPct}%::${r.line}. Main's shared caches risk LRU eviction; check for PR-branch caches saving large entries (#3087).`);
  }
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${r.over ? '⚠️ ' : ''}${r.line}\n`);
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main(process.argv.slice(2));
