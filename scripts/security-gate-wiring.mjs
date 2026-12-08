// Wiring rule for the release security gate (#2673), shared by its test
// (scripts/security-gate-wiring.test.mjs) and runnable on its own:
//   node scripts/security-gate-wiring.mjs   (exit 1 on any violation)
//
// Every job that publishes (scripts/lib-publish-jobs.mjs decides what that
// means) must transitively `needs` a job that calls
// ./.github/workflows/security-gate.yml, so no new publish workflow can skip
// it. When the publish job's `if:` uses a status function (`!cancelled()`,
// `always()`, `failure()`, `success()`) — which makes it run even after a
// needed job failed — it must also require `needs.<gate>.result == 'success'`.
// Each gate call must pass the override variables, a valid mode, the
// least-privilege permissions and the App key, and a tag-triggered workflow
// must check `refs/heads/main` at the tagged `github.sha` (code scanning does
// not analyse tags).
import { pathToFileURL } from 'node:url';
import { parse } from 'yaml';
import { NON_RELEASE_PUBLISHERS, jobsOf, publishes, readWorkflow, workflowFiles } from './lib-publish-jobs.mjs';

export const GATE_WORKFLOW = './.github/workflows/security-gate.yml';
const STATUS_FN = /\b(cancelled|always|failure|success)\s*\(/;

const asList = (v) => (v == null ? [] : Array.isArray(v) ? v : [v]);

function tagTriggered(doc) {
  const on = doc.on ?? doc[true]; // YAML 1.1 parsers may read `on` as true
  return Boolean(on && typeof on === 'object' && on.push && asList(on.push.tags).length);
}

/** Every job id `id` needs, directly or transitively. */
export function ancestors(jobs, id, seen = new Set()) {
  for (const dep of asList(jobs[id]?.needs)) {
    if (seen.has(dep)) continue;
    seen.add(dep);
    ancestors(jobs, dep, seen);
  }
  return seen;
}

/** Violations of the gate call itself. */
export function gateCallViolations(doc, id, job) {
  const why = [];
  const w = job.with ?? {};
  if (!['report', 'enforce', "${{ inputs.mode || 'report' }}"].includes(w.mode)) why.push(`${id}: \`with.mode\` must be report or enforce (or a dispatch input) (got ${JSON.stringify(w.mode)})`);
  if (w['override-reason'] !== '${{ vars.SECURITY_GATE_OVERRIDE_REASON }}') why.push(`${id}: must pass override-reason: \${{ vars.SECURITY_GATE_OVERRIDE_REASON }}`);
  if (w['override-expires'] !== '${{ vars.SECURITY_GATE_OVERRIDE_EXPIRES }}') why.push(`${id}: must pass override-expires: \${{ vars.SECURITY_GATE_OVERRIDE_EXPIRES }}`);
  if (job.secrets?.RELEASE_APP_PRIVATE_KEY !== '${{ secrets.RELEASE_APP_PRIVATE_KEY }}') why.push(`${id}: must pass the RELEASE_APP_PRIVATE_KEY secret`);
  if (job.permissions?.['security-events'] !== 'read') why.push(`${id}: needs permissions security-events: read`);
  if (tagTriggered(doc)) {
    if (w.ref !== 'refs/heads/main') why.push(`${id}: tag-triggered, so \`with.ref\` must be refs/heads/main (code scanning does not analyse tags)`);
    if (w.sha !== '${{ github.sha }}') why.push(`${id}: tag-triggered, so \`with.sha\` must be \${{ github.sha }} (the tagged commit)`);
  }
  return why;
}

/** All violations in one workflow `text` named `file`. */
export function violations(file, text) {
  const doc = parse(text) ?? {};
  const jobs = doc.jobs ?? {};
  const gates = new Set(Object.keys(jobs).filter((id) => jobs[id]?.uses === GATE_WORKFLOW));
  const why = [];
  for (const id of gates) why.push(...gateCallViolations(doc, id, jobs[id]).map((w) => `${file}:${w}`));
  for (const job of jobsOf(text)) {
    if (!publishes(job)) continue;
    const key = `${file}:${job.id}`;
    if (key in NON_RELEASE_PUBLISHERS) continue;
    const reach = ancestors(jobs, job.id);
    if (![...reach].some((d) => gates.has(d))) {
      why.push(`${key} publishes without (transitively) needing a job that uses ${GATE_WORKFLOW}`);
      continue;
    }
    const cond = String(jobs[job.id]?.if ?? '');
    if (STATUS_FN.test(cond)) {
      const direct = asList(jobs[job.id]?.needs).filter((d) => gates.has(d));
      const required = direct.some((g) => new RegExp(`needs\\.${g}\\.result\\s*==\\s*'success'`).test(cond));
      if (!required) why.push(`${key} uses a status function in \`if:\` so it must list the gate in \`needs\` and require needs.<gate>.result == 'success'`);
    }
  }
  return why;
}

export function allViolations() {
  return workflowFiles().flatMap((f) => violations(f, readWorkflow(f)));
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const v = allViolations();
  for (const line of v) console.error(line);
  process.exit(v.length ? 1 : 0);
}
