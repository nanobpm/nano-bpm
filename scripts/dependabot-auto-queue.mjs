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
//   that posts queue comments. Prints `queue`, `rerun <job-id>...`
//   or `skip: <reason>`
//   on stdout and always exits 0 on a well-formed input.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const DEPENDABOT = "dependabot[bot]";
export const QUEUE_COMMAND = "@mergifyio queue";
// The bot login of the GitHub App (vars.RELEASE_APP_ID) that posts the queue
// comment. Mergify only accepts `queue` from senders allowed by
// `commands_restrictions` in .mergify.yml, which must name this login (#2686).
export const QUEUE_APP_LOGIN = "nanobpm-release[bot]";
// A hidden marker that ties a queue comment to the head SHA it was posted for,
// so the same head is never queued twice (CI completes once per workflow run,
// and several runs can finish on one head).
export const markerFor = (sha) => `<!-- dependabot-auto-queue sha=${sha} -->`;
// A hidden marker recording that we re-ran one cancelled required check of a
// head (#3193). One re-run per (head SHA, check name): a check cancelled again
// after it is held for a human instead of looping. Keyed on the name, not the
// job id, because a re-run gives the job a new id.
export const rerunMarkerFor = (sha, name) =>
  `<!-- dependabot-auto-queue rerun sha=${sha} check=${encodeURIComponent(name)} -->`;

export function readRequiredChecks(agentsMd) {
  const blocks = [...agentsMd.matchAll(/```merge-protocol\s*\n([\s\S]*?)\n```/g)];
  if (blocks.length !== 1) throw new Error("AGENTS.md must contain one merge-protocol block");
  return JSON.parse(blocks[0][1]).requiredChecks;
}

// Normalise a statusCheckRollup entry (CheckRun or StatusContext).
function checkState(entry) {
  if (entry.__typename === "StatusContext") {
    const s = String(entry.state ?? "").toUpperCase();
    const startedAt = entry.startedAt ?? "";
    if (s === "SUCCESS") return { name: entry.context, done: true, conclusion: "success", startedAt };
    if (s === "PENDING" || s === "EXPECTED") return { name: entry.context, done: false, startedAt };
    return { name: entry.context, done: true, conclusion: "failure", startedAt };
  }
  const startedAt = entry.startedAt ?? "";
  const done = String(entry.status ?? "").toUpperCase() === "COMPLETED";
  return {
    name: entry.name,
    workflow: entry.workflowName ?? "",
    run: runIdOf(entry.detailsUrl),
    job: jobIdOf(entry.detailsUrl),
    done,
    conclusion: done ? String(entry.conclusion ?? "").toLowerCase() : undefined,
    startedAt,
    completedAt: done ? entry.completedAt ?? "" : "",
  };
}

const PASSING = new Set(["success", "skipped", "neutral"]);

// The Actions workflow run a CheckRun belongs to, from its detailsUrl
// (`.../actions/runs/<run>/job/<job>`); null when it is not an Actions job.
export function runIdOf(detailsUrl) {
  const m = /\/actions\/runs\/(\d+)(?:\/|$)/.exec(String(detailsUrl ?? ""));
  return m ? BigInt(m[1]) : null;
}

// The Actions job id of a CheckRun, from its detailsUrl; null when absent.
// Reruns target these job ids (#3193), never a whole run's `--failed` set:
// that would also re-run genuinely failed (non-required) jobs, which is the
// CI re-run-on-fail AGENTS.md forbids.
export function jobIdOf(detailsUrl) {
  const m = /\/actions\/runs\/\d+\/job\/(\d+)(?:[/?#]|$)/.exec(String(detailsUrl ?? ""));
  return m ? BigInt(m[1]) : null;
}

// Judge each workflow run as a whole (#3089). A run that finished with a
// cancelled job is superseded once a later run of the same workflow (on this
// same head: the rollup is per head SHA) has finished; its jobs are dropped and
// the later run is judged on its own jobs (so a later failure or cancellation
// still blocks). Without this, a job that exists only in the cancelled run
// (an unexpanded matrix placeholder such as `Build ${{ matrix.asset }}`, or a
// job the later run names differently) is never replaced by a newer
// same-named success and blocks the PR forever.
// Whether two job names denote the same job across attempts. An unexpanded
// matrix placeholder (`Build ${{ matrix.asset }}`, from an attempt cancelled
// before expansion) matches any expansion of it (`Build linux`).
export function sameJob(a, b) {
  if (a === b) return true;
  const pattern = (n) => {
    const parts = String(n).split(/\$\{\{[^}]*\}\}/);
    if (parts.length < 2) return null;
    return new RegExp(`^${parts.map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join(".+")}$`);
  };
  const pa = pattern(a);
  const pb = pattern(b);
  return Boolean((pa && pa.test(b)) || (pb && pb.test(a)));
}

export function dropSupersededRuns(checks) {
  const runs = new Map(); // `${workflow}\0${run}` -> jobs
  for (const c of checks) {
    if (c.run == null) continue;
    const key = `${c.workflow}\u0000${c.run}`;
    if (!runs.has(key)) runs.set(key, []);
    runs.get(key).push(c);
  }
  // Split each run into its attempts. The rollup carries no attempt number, but
  // a rerun can only start once the previous attempt has wholly finished, so a
  // job that starts after every earlier-starting job has completed opens a new
  // attempt — but only if it repeats a job name of the current attempt (a rerun
  // re-executes the same jobs; a dependent `needs:` job with `if: always()` that
  // starts after its predecessors finished is still the same attempt). Without
  // completedAt or a repeated name no boundary is found (one attempt: fail safe).
  const units = []; // { workflow, run, attempt, jobs }
  for (const jobs of runs.values()) {
    const sorted = [...jobs].sort((a, b) => (a.startedAt < b.startedAt ? -1 : a.startedAt > b.startedAt ? 1 : 0));
    let unit = null;
    let lastEnd = "";
    for (const j of sorted) {
      const boundary = unit && j.startedAt && lastEnd && unit.jobs.every((x) => x.done && x.completedAt) && j.startedAt > lastEnd && unit.jobs.some((x) => sameJob(x.name, j.name));
      if (!unit || boundary) {
        unit = { workflow: j.workflow, run: j.run, attempt: units.filter((u) => u.workflow === j.workflow && u.run === j.run).length, jobs: [] };
        units.push(unit);
      }
      unit.jobs.push(j);
      if (j.completedAt > lastEnd) lastEnd = j.completedAt;
    }
  }
  // A skipped job never ran: GitHub stamps it with placeholder times (often
  // completedAt < startedAt), so only jobs that ran define a unit's time span.
  const ran = (u) => {
    const r = u.jobs.filter((j) => j.conclusion !== "skipped");
    return r.length ? r : u.jobs;
  };
  const firstStart = (u) => ran(u).reduce((m, j) => (m === null || j.startedAt < m ? j.startedAt : m), null) ?? "";
  const lastStart = (u) => ran(u).reduce((m, j) => (j.startedAt > m ? j.startedAt : m), "");
  const finished = (u) => u.jobs.every((j) => j.done);
  const dropped = new Set();
  for (const r of units) {
    const cancelled = finished(r) && r.jobs.some((j) => j.conclusion === "cancelled");
    if (!cancelled) continue;
    // Only an unambiguously later attempt supersedes: a later (run id, attempt)
    // whose every job started no earlier than r's last job. Comparing whole
    // job-start ranges, not just each unit's latest start, means a staggered
    // later run (one job before r's rerun, one after) does not hide r's rerun.
    const later = (s) =>
      (s.run > r.run || (s.run === r.run && s.attempt > r.attempt)) && firstStart(s) >= lastStart(r);
    const supersedors = units.filter((s) => s.workflow === r.workflow && finished(s) && later(s));
    if (!supersedors.length) continue;
    // A later run id is a fresh run of the whole workflow, so it replaces all of
    // r. A later attempt of the SAME run id may be a partial rerun (only some
    // jobs re-executed), so it replaces only the jobs it repeats: an unreplaced
    // failure or cancellation of r still blocks.
    const wholeRun = supersedors.some((s) => s.run > r.run);
    const replaced = (j) => wholeRun || supersedors.some((s) => s.jobs.some((x) => sameJob(x.name, j.name)));
    // Drop only r's non-passing jobs: its passing ones can only report green
    // and are still out-ranked per name by any newer execution.
    for (const j of r.jobs) if (!PASSING.has(j.conclusion) && replaced(j)) dropped.add(j);
  }
  return checks.filter((c) => !dropped.has(c));
}

// A queue marker records only that we ONCE asked to queue this head; whether
// the PR is in the queue NOW is Mergify's latest status payload (#3156). After
// a dequeue (failed batch, checks timeout, queue deadlock) the marker remains,
// so reading the marker alone orphans the PR until Dependabot pushes again.
// Re-queues are bounded per head SHA so a PR that genuinely fails cannot loop.
export const MAX_QUEUES_PER_SHA = 3;
export const MERGIFY_LOGINS = new Set(["mergify[bot]", "app/mergify"]);

// The `state` of a Mergify payload comment (`queued`, `checking`, `dequeued`,
// `merged`, ...), or null if the body carries no payload.
export function mergifyPayloadState(body) {
  const m = /-\*- Mergify Payload -\*-\s*([\s\S]*?)\s*-\*- Mergify Payload End -\*-/.exec(String(body ?? ""));
  if (!m) return null;
  try {
    const state = JSON.parse(m[1])?.state;
    return typeof state === "string" ? state : null;
  } catch {
    return null;
  }
}

// `comments` are chronological (REST issue comments order). Returns how many
// queue markers our bot posted for this head and the state of the latest
// Mergify payload comment posted after the last such marker (null if Mergify
// has not reported yet, which is treated as still queued: fail closed).
export function queueState(comments, marker, byBot) {
  let markers = 0;
  let last = -1;
  comments.forEach((c, i) => {
    if (byBot(c.author?.login) && String(c.body ?? "").includes(marker)) {
      markers += 1;
      last = i;
    }
  });
  let state = null;
  if (last >= 0)
    for (let i = last + 1; i < comments.length; i++) {
      if (!MERGIFY_LOGINS.has(comments[i].author?.login)) continue;
      const s = mergifyPayloadState(comments[i].body);
      if (s) state = s;
    }
  return { markers, state };
}

/**
 * Pure decision: returns { queue: boolean, reason: string, rerun?: bigint[] }.
 *
 * Only the required checks (the AGENTS.md merge-protocol, the one source of
 * truth shared with branch protection and Mergify `merge_protections`) gate the
 * decision (#3193). A non-required check (a cache-warming job, a job gated off
 * for PRs such as the darwin dry run) cannot block the merge, so it does not
 * hold the queue either. `gate(name)` overrides which check names gate; it
 * defaults to the required set.
 *
 * A required check whose latest run is `cancelled` (not superseded) is neither
 * green nor failing: nothing re-runs it, so instead of skipping forever the
 * decision asks for ONE re-run of its cancelled job per head SHA (`rerun`,
 * recorded with rerunMarkerFor). GitHub refuses a second job re-run while the
 * run's new attempt is queued or running, so at most one job per run is re-run
 * per sweep; the run's other cancelled jobs follow once that attempt finishes.
 * The marker is posted before the re-run is requested (a reservation), so a
 * re-run GitHub refuses (e.g. a sibling job from a stale attempt) also spends
 * the allowance: cancelled again, or refused, a check is held with a reason a
 * human can act on rather than retried forever.
 */
// `queueBot` is the login of the App that posts the queue comment; only its
// markers count, so nobody else can suppress the auto-queue by posting one.
export function decide(pr, requiredChecks, queueBot, { gate } = {}) {
  const skip = (reason) => ({ queue: false, reason });
  if (pr.author?.login !== DEPENDABOT && pr.author?.login !== "app/dependabot")
    return skip(`author ${pr.author?.login} is not ${DEPENDABOT}`);
  if (pr.baseRefName !== "main") return skip(`base ${pr.baseRefName} is not main`);
  if (pr.isDraft) return skip("draft");
  if (pr.mergeable !== "MERGEABLE") return skip(`mergeable=${pr.mergeable}`);
  const marker = markerFor(pr.headRefOid);
  if (!queueBot) throw new Error("queueBot (the queueing App's login) is required");
  const bot = String(queueBot).replace(/^app\//, "").replace(/\[bot\]$/, "");
  // Only bot spellings count: a user login equal to the slug is a different
  // account (App slugs and user logins are separate namespaces).
  const byBot = (login) => login === `app/${bot}` || login === `${bot}[bot]`;
  const queued = queueState(pr.comments ?? [], marker, byBot);
  if (queued.markers >= MAX_QUEUES_PER_SHA)
    return skip(`queued ${queued.markers} times for ${pr.headRefOid}; not re-queueing (limit ${MAX_QUEUES_PER_SHA})`);
  if (queued.markers > 0 && queued.state !== "dequeued")
    return skip(`already queued for ${pr.headRefOid} (merge queue state: ${queued.state ?? "unknown"})`);

  const requiredNames = new Set(requiredChecks.map((c) => c.name));
  const gates = gate ?? ((name) => requiredNames.has(name));

  // Per workflow + name, keep every execution that no other execution is
  // unambiguously newer than (#3089). A not-yet-finished run is always newest
  // (a queued re-run has no real startedAt). Between two finished executions,
  // b dominates a only when both its run id and its startedAt are at least a's
  // (and not both equal): run ids are monotonic per *run*, but a rerun keeps its
  // original id while carrying a later startedAt. When the two orders disagree
  // neither dominates, so both are kept and any non-passing one blocks (fail
  // closed). Dominance is a strict partial order, so the kept set — and the
  // decision — does not depend on rollup entry order.
  const dominates = (b, a) => {
    if (a.done !== b.done) return !b.done;
    if (!b.done) return false;
    const idGe = a.run == null || b.run == null ? true : b.run >= a.run;
    const idGt = a.run != null && b.run != null && b.run > a.run;
    return idGe && b.startedAt >= a.startedAt && (idGt || b.startedAt > a.startedAt);
  };
  const groups = new Map();
  for (const c of dropSupersededRuns((pr.statusCheckRollup ?? []).map(checkState))) {
    const key = `${c.workflow ?? ""}\u0000${c.name}`;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(c);
  }
  const latest = [];
  for (const g of groups.values())
    for (const c of g) if (!g.some((o) => o !== c && dominates(o, c))) latest.push(c);
  const checks = latest.filter((c) => gates(c.name));
  // A finished gating check that failed blocks: a red PR is triaged.
  const failed = checks.filter((c) => c.done && !PASSING.has(c.conclusion) && c.conclusion !== "cancelled");
  if (failed.length) return skip(`failing: ${failed.map((c) => c.name).join(", ")}`);
  const pending = checks.filter((c) => !c.done);
  if (pending.length) return skip(`pending: ${pending.map((c) => c.name).join(", ")}`);
  const cancelled = checks.filter((c) => c.done && c.conclusion === "cancelled");
  if (cancelled.length) {
    const names = cancelled.map((c) => c.name).join(", ");
    const comments = (pr.comments ?? []).filter((c) => byBot(c.author?.login)).map((c) => String(c.body ?? ""));
    const rerunBefore = cancelled.filter((c) => comments.some((b) => b.includes(rerunMarkerFor(pr.headRefOid, c.name))));
    if (rerunBefore.length || cancelled.some((c) => c.run == null || c.job == null))
      return skip(
        `cancelled: ${names}; ${rerunBefore.length ? `re-run already requested once for ${pr.headRefOid}: ${rerunBefore.map((c) => c.name).join(", ")}` : "not an Actions run"}` +
          ` — re-run it by hand (gh run rerun --job <id>) or investigate why it was cancelled`,
      );
    // One job per run per sweep: a second `gh run rerun --job` on a run whose
    // new attempt is already queued is refused by GitHub.
    // The allowance is per (head SHA, check name) (#3195): when an older run is
    // re-run after a newer one, neither dominates and the same name is
    // cancelled in several runs. Re-run only its newest execution (latest
    // startedAt, then highest run id), whatever the rollup order.
    const newest = new Map();
    for (const c of cancelled) {
      const n = newest.get(c.name);
      if (!n || c.startedAt > n.startedAt || (c.startedAt === n.startedAt && c.run > n.run)) newest.set(c.name, c);
    }
    const perRun = new Map();
    for (const c of cancelled)
      if (newest.get(c.name) === c && !perRun.has(c.run)) perRun.set(c.run, { job: c.job, name: c.name });
    const rerunChecks = [...perRun.values()];
    const jobs = rerunChecks.map((c) => c.job);
    return { queue: false, rerun: jobs, rerunChecks, reason: `cancelled: ${names}; re-running job(s) ${jobs.join(", ")} once` };
  }

  for (const { name, acceptedConclusions } of requiredChecks) {
    const runs = checks.filter((c) => c.name === name);
    if (!runs.length) return skip(`required check missing: ${name}`);
    const bad = runs.find((c) => !acceptedConclusions.includes(c.conclusion));
    if (bad) return skip(`required check ${name} is ${bad.conclusion}`);
  }
  return { queue: true, reason: "all required checks green" };
}

// `checks`: the accepted [{ job, name }] entries of decide()'s rerunChecks.
export function rerunComment(sha, checks) {
  const list = checks.map((c) => `${c.name} (job ${c.job})`).join(", ");
  return `Requesting a re-run of cancelled required check(s) ${list} once for this head; nothing else re-runs a cancelled check.\n\n${checks.map((c) => rerunMarkerFor(sha, c.name)).join("\n")}\n`;
}

export function queueComment(sha) {
  return `${QUEUE_COMMAND}\n\n${markerFor(sha)}\n`;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const pr = JSON.parse(readFileSync(process.argv[2], "utf8"));
  const agents = readFileSync(new URL("../AGENTS.md", import.meta.url), "utf8");
  const { queue, reason, rerun, rerunChecks } = decide(pr, readRequiredChecks(agents), process.env.QUEUE_BOT);
  if (process.argv[3] === "--rerun-comment") {
    // `<pr.json> --rerun-comment <job id>...` prints the reservation marker
    // comment, posted BEFORE those jobs' re-run is requested.
    const accepted = new Set(process.argv.slice(4));
    process.stdout.write(rerunComment(pr.headRefOid, (rerunChecks ?? []).filter((c) => accepted.has(String(c.job)))));
  } else {
    // `rerun <job-id>...` asks the caller to re-run exactly those cancelled
    // jobs, reserving them first with `--rerun-comment` (#3193).
    console.log(queue ? "queue" : rerun ? `rerun ${rerun.join(" ")}` : `skip: ${reason}`);
  }
}
