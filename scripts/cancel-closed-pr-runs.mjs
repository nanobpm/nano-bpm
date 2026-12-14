#!/usr/bin/env node
// Select the in-flight workflow runs that belong to a closed PR (#3146).
//
// Run by .github/workflows/cancel-closed-pr-runs.yml when a PR closes (or a
// `mergify/merge-queue/*` branch is deleted). CI and Publish c8ctl binaries use
// a per-run concurrency group for pull_request (#2768), so closing a PR never
// cancels its runs: evicted Mergify batch drafts kept the macOS runners busy
// for hours. This picks the runs to cancel; the workflow cancels them.
//
// Usage: node scripts/cancel-closed-pr-runs.mjs <runs.json>
//   <runs.json> is a JSON array of workflow-run objects (the REST
//   `actions/runs` `workflow_runs[]` shape). The closed PR is described by env:
//   REPO (owner/name), PR_NUMBER (empty on a branch delete), HEAD_SHA (empty on
//   a branch delete), HEAD_BRANCH, DEFAULT_BRANCH (default `main`), CLOSED_AT
//   (the PR's close time; empty on a branch delete).
//   Prints one run id per line.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

// Workflows whose pull_request runs are worth cancelling once their PR is gone.
export const WORKFLOWS = ["CI", "Publish c8ctl binaries"];
export const ACTIVE = new Set(["queued", "in_progress", "waiting", "pending", "requested"]);

/**
 * Pure selection. `pr` = { repo, number, headSha, headBranch, defaultBranch }.
 * A run is selected only if it is an active pull_request run of a listed
 * workflow from this repository, and it belongs to the closed PR: its
 * `pull_requests` names the PR, or (when it names no PR at all, as for a
 * Mergify draft) its head SHA or head branch is the PR's. A run of the default
 * branch, or one attributed to a different PR (even alongside this one), is never selected. When
 * `pr.closedAt` is set, only runs created at or before the close are selected,
 * so a delayed handler never cancels fresh CI of a reopened PR (a run with no
 * parseable `created_at`, or an unparseable cutoff, is never selected).
 */
export function selectRuns(runs, pr) {
  const defaultBranch = pr.defaultBranch || "main";
  const number = pr.number ? Number(pr.number) : null;
  const cutoff = pr.closedAt ? Date.parse(pr.closedAt) : null;
  if (cutoff !== null && Number.isNaN(cutoff)) return [];
  const ids = [];
  for (const run of runs) {
    if (!WORKFLOWS.includes(run.name)) continue;
    if (run.event !== "pull_request") continue;
    if (!ACTIVE.has(run.status)) continue;
    if (run.head_repository?.full_name !== pr.repo) continue;
    if (!run.head_branch || run.head_branch === defaultBranch) continue;
    if (cutoff !== null) {
      const created = Date.parse(run.created_at ?? "");
      if (Number.isNaN(created) || created > cutoff) continue;
    }
    const linked = (run.pull_requests ?? []).map((p) => Number(p.number));
    let mine;
    if (linked.length > 0) {
      mine = number !== null && linked.every((n) => n === number);
    } else {
      mine =
        (Boolean(pr.headSha) && run.head_sha === pr.headSha) ||
        (Boolean(pr.headBranch) && pr.headBranch !== defaultBranch && run.head_branch === pr.headBranch);
    }
    if (mine) ids.push(run.id);
  }
  return ids;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const runs = JSON.parse(readFileSync(process.argv[2], "utf8"));
  const ids = selectRuns(runs, {
    repo: process.env.REPO,
    number: process.env.PR_NUMBER,
    headSha: process.env.HEAD_SHA,
    headBranch: process.env.HEAD_BRANCH,
    defaultBranch: process.env.DEFAULT_BRANCH,
    closedAt: process.env.CLOSED_AT,
  });
  for (const id of ids) process.stdout.write(`${id}\n`);
}
