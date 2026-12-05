// Startup-failure guard (#2505).
//
// A workflow run that GitHub rejects before scheduling any job ends with
// conclusion `startup_failure`: no job runs, no check is posted, nothing goes
// red on a PR. dependabot-push.yml sat in that state on every run (a
// `pull_request_target` policy restriction) and nobody noticed. The scheduled
// workflow-startup-guard.yml feeds the repository's recent runs to
// `startupFailures` and fails when any are found, so a silently rejected
// workflow surfaces within a day.
//
// Usage: node scripts/workflow-startup-guard.mjs runs.json
//   runs.json: an array of workflow-run objects (GitHub REST `workflow_runs`).

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

/** Runs GitHub rejected at startup, deduplicated to one line per workflow. */
export function startupFailures(runs) {
  const byPath = new Map();
  for (const r of runs) {
    if (r?.conclusion !== "startup_failure") continue;
    const key = r.path ?? r.name;
    const seen = byPath.get(key);
    if (seen) seen.count += 1;
    else byPath.set(key, { workflow: key, event: r.event, url: r.html_url, count: 1 });
  }
  return [...byPath.values()].sort((a, b) => a.workflow.localeCompare(b.workflow));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const runs = JSON.parse(readFileSync(process.argv[2], "utf8"));
  const bad = startupFailures(runs);
  for (const b of bad)
    console.log(`::error::${b.workflow} (${b.event}): ${b.count} startup_failure run(s), e.g. ${b.url}`);
  if (bad.length) process.exit(1);
  console.log(`no startup_failure among ${runs.length} recent run(s)`);
}

// True when the workflow source names the `pull_request_target` trigger in any
// spelling (bare, quoted key, flow list/mapping). Comments are stripped first;
// the token is matched anywhere else, so it fails closed on unusual syntax.
export function usesForbiddenTrigger(src) {
  const code = src
    .split("\n")
    .map((line) => line.replace(/(^|\s)#.*$/, ""))
    .join("\n");
  return /\bpull_request_target\b/.test(code);
}
