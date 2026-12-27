#!/usr/bin/env node
// Fail-closed aggregate gate for a required check that stands for several jobs
// (the split `server (clippy + test)` gate, #2422). Usage, from an aggregator
// job with `if: always()` and the members in `needs:`:
//
//   env:
//     NEEDS: ${{ toJSON(needs) }}
//   run: node scripts/ci-needs-gate.mjs server-clippy server-build server-test
//
// Exits 0 only when EVERY named job's `result` is exactly `success`. Anything
// else — failure, cancelled, skipped (a lost runner, an upstream failure), a
// job missing from `needs`, unparseable input, or no jobs named — exits 1.
//
// `job?` also accepts `skipped`, for a job that may not apply to the run (the
// `merge-gates` job, #4660). It must still be in `needs`.
import { realpathSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

/** The reasons the gate fails; empty means every named job succeeded. */
export function gateFailures(needsJson, jobs) {
  if (jobs.length === 0) return ['no jobs named: the gate must name the jobs it aggregates'];
  let needs;
  try {
    needs = JSON.parse(needsJson ?? '');
  } catch {
    return ['NEEDS is not valid JSON (set NEEDS: ${{ toJSON(needs) }})'];
  }
  if (needs === null || typeof needs !== 'object' || Array.isArray(needs)) return ['NEEDS is not a JSON object'];
  const out = [];
  for (const arg of jobs) {
    const optional = arg.endsWith('?');
    const j = optional ? arg.slice(0, -1) : arg;
    const has = Object.prototype.hasOwnProperty.call(needs, j);
    const r = has && needs[j] && typeof needs[j] === 'object' ? needs[j].result : undefined;
    if (r === 'success' || (optional && r === 'skipped')) continue;
    out.push(`${j}: ${has ? JSON.stringify(r ?? null) : 'not in needs'} (want "success"${optional ? ' or "skipped"' : ''})`);
  }
  return out;
}

function isMain() {
  try {
    return realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
}

if (isMain()) {
  const jobs = process.argv.slice(2);
  const failures = gateFailures(process.env.NEEDS, jobs);
  for (const f of failures) console.error(`ci-needs-gate: ${f}`);
  if (failures.length === 0) console.log(`ci-needs-gate: all succeeded: ${jobs.join(' ')}`);
  process.exit(failures.length === 0 ? 0 : 1);
}
