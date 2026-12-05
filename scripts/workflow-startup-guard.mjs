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
// Usage: GH_TOKEN=... REPO=owner/name node scripts/workflow-startup-guard.mjs SINCE_ISO
//
// Runs are paged newest-first WITHOUT a `created` search filter: GitHub caps
// filtered workflow-run searches at 1,000 results, which this repo exceeds in
// under a day, so a filtered query would silently drop part of the window.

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

/**
 * Collects runs created at or after `since` by paging newest-first until a
 * page reaches past `since` or runs out. `fetchPage(n)` returns page n's
 * `workflow_runs` array (1-based). No result cap: it stops on age, not count.
 */
export async function collectRecentRuns(fetchPage, since) {
  const cutoff = Date.parse(since);
  if (Number.isNaN(cutoff)) throw new Error(`invalid since: ${since}`);
  const out = [];
  for (let page = 1; ; page++) {
    const runs = await fetchPage(page);
    if (!Array.isArray(runs) || runs.length === 0) return out;
    let reachedCutoff = false;
    for (const r of runs) {
      const t = Date.parse(r?.created_at);
      if (Number.isNaN(t) || t >= cutoff) out.push(r);
      else reachedCutoff = true;
    }
    if (reachedCutoff) return out;
  }
}

async function fetchRunsPage(repo, token, page) {
  const res = await fetch(
    `https://api.github.com/repos/${repo}/actions/runs?per_page=100&page=${page}`,
    { headers: { authorization: `Bearer ${token}`, accept: "application/vnd.github+json" } },
  );
  if (!res.ok) throw new Error(`GET runs page ${page}: HTTP ${res.status}`);
  return (await res.json()).workflow_runs;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { REPO, GH_TOKEN } = process.env;
  if (!REPO || !GH_TOKEN) throw new Error("REPO and GH_TOKEN must be set");
  const runs = await collectRecentRuns((p) => fetchRunsPage(REPO, GH_TOKEN, p), process.argv[2]);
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
