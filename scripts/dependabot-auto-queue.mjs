#!/usr/bin/env node
// Decide whether a Dependabot PR may be queued with `@mergifyio queue` (#2483).
//
// Run by .github/workflows/dependabot-auto-queue.yml after CI completes. It
// replaces the sunset Mergify `pull_request_rules` auto-queue rule, which never
// fired. The required check names are read from the canonical `merge-protocol`
// block in AGENTS.md, so this gate cannot drift from branch protection or the
// Mergify `merge_protections`.
//
// Usage: node scripts/dependabot-auto-queue.mjs <pr.json>
//   <pr.json> is `gh pr view N --json author,baseRefName,isDraft,mergeable,
//   headRefOid,statusCheckRollup,comments`; env QUEUE_BOT is the App slug
//   that posts queue comments. Prints `queue` or `skip: <reason>`
//   on stdout and always exits 0 on a well-formed input.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const DEPENDABOT = "dependabot[bot]";
export const QUEUE_COMMAND = "@mergifyio queue";
// A hidden marker that ties a queue comment to the head SHA it was posted for,
// so the same head is never queued twice (CI completes once per workflow run,
// and several runs can finish on one head).
export const markerFor = (sha) => `<!-- dependabot-auto-queue sha=${sha} -->`;

export function readRequiredChecks(agentsMd) {
  const blocks = [...agentsMd.matchAll(/```merge-protocol\s*\n([\s\S]*?)\n```/g)];
  if (blocks.length !== 1) throw new Error("AGENTS.md must contain one merge-protocol block");
  return JSON.parse(blocks[0][1]).requiredChecks;
}

// Normalise a statusCheckRollup entry (CheckRun or StatusContext).
function checkState(entry) {
  if (entry.__typename === "StatusContext") {
    const s = String(entry.state ?? "").toUpperCase();
    if (s === "SUCCESS") return { name: entry.context, done: true, conclusion: "success" };
    if (s === "PENDING" || s === "EXPECTED") return { name: entry.context, done: false };
    return { name: entry.context, done: true, conclusion: "failure" };
  }
  const done = String(entry.status ?? "").toUpperCase() === "COMPLETED";
  return {
    name: entry.name,
    done,
    conclusion: done ? String(entry.conclusion ?? "").toLowerCase() : undefined,
  };
}

const PASSING = new Set(["success", "skipped", "neutral"]);

/** Pure decision: returns { queue: boolean, reason: string }. */
// `queueBot` is the login of the App that posts the queue comment; only its
// markers count, so nobody else can suppress the auto-queue by posting one.
export function decide(pr, requiredChecks, queueBot) {
  const skip = (reason) => ({ queue: false, reason });
  if (pr.author?.login !== DEPENDABOT && pr.author?.login !== "app/dependabot")
    return skip(`author ${pr.author?.login} is not ${DEPENDABOT}`);
  if (pr.baseRefName !== "main") return skip(`base ${pr.baseRefName} is not main`);
  if (pr.isDraft) return skip("draft");
  if (pr.mergeable !== "MERGEABLE") return skip(`mergeable=${pr.mergeable}`);
  const marker = markerFor(pr.headRefOid);
  if (!queueBot) throw new Error("queueBot (the queueing App's login) is required");
  const bot = String(queueBot).replace(/^app\//, "").replace(/\[bot\]$/, "");
  const byBot = (login) =>
    String(login ?? "").replace(/^app\//, "").replace(/\[bot\]$/, "") === bot;
  if ((pr.comments ?? []).some((c) => byBot(c.author?.login) && String(c.body ?? "").includes(marker)))
    return skip(`already queued for ${pr.headRefOid}`);

  const checks = (pr.statusCheckRollup ?? []).map(checkState);
  // Any finished check that failed (required or not) blocks: a red PR is triaged.
  const failed = checks.filter((c) => c.done && !PASSING.has(c.conclusion));
  if (failed.length) return skip(`failing: ${failed.map((c) => c.name).join(", ")}`);
  const pending = checks.filter((c) => !c.done);
  if (pending.length) return skip(`pending: ${pending.map((c) => c.name).join(", ")}`);

  for (const { name, acceptedConclusions } of requiredChecks) {
    // Several runs can report the same name; the newest one is last.
    const runs = checks.filter((c) => c.name === name);
    if (!runs.length) return skip(`required check missing: ${name}`);
    const last = runs[runs.length - 1];
    if (!acceptedConclusions.includes(last.conclusion))
      return skip(`required check ${name} is ${last.conclusion}`);
  }
  return { queue: true, reason: "all required checks green" };
}

export function queueComment(sha) {
  return `${QUEUE_COMMAND}\n\n${markerFor(sha)}\n`;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const pr = JSON.parse(readFileSync(process.argv[2], "utf8"));
  const agents = readFileSync(new URL("../AGENTS.md", import.meta.url), "utf8");
  const { queue, reason } = decide(pr, readRequiredChecks(agents), process.env.QUEUE_BOT);
  console.log(queue ? "queue" : `skip: ${reason}`);
}
