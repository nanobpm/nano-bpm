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
// Each gate call must pass the override variables, mode enforce (#2682), the
// least-privilege permissions and the App key, and a tag-triggered workflow
// must check `refs/heads/main` at the tagged `github.sha` (code scanning does
// not analyse tags).
import { pathToFileURL } from 'node:url';
import { parse } from 'yaml';
import { NON_RELEASE_PUBLISHERS, jobsOf, publishes, readWorkflow, workflowFiles } from './lib-publish-jobs.mjs';

export const GATE_WORKFLOW = './.github/workflows/security-gate.yml';
const STATUS_FN = /\b(cancelled|always|failure|success)\s*\(/i; // Actions function names are case-insensitive

const asList = (v) => (v == null ? [] : Array.isArray(v) ? v : [v]);

/**
 * Whether a tag push can trigger the workflow. Fails closed: every `push`
 * spelling runs on tags (`on: push`, `on: [push]`, a bare `push:`, `tags` or
 * `tags-ignore` filters, a paths-only filter) unless it filters on branches
 * only, which GitHub documents as not running for tags.
 */
export function tagTriggered(doc) {
  const on = doc.on ?? doc[true]; // YAML 1.1 parsers may read `on` as true
  if (on == null) return false;
  if (typeof on === 'string' || Array.isArray(on)) return asList(on).includes('push');
  if (typeof on !== 'object' || !('push' in on)) return false;
  const push = on.push;
  if (push == null || typeof push !== 'object') return true;
  const has = (k) => k in push;
  if (has('tags') || has('tags-ignore')) return true;
  return !(has('branches') || has('branches-ignore'));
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

/**
 * Strip `${{ }}` and any parentheses that enclose the whole expression.
 * Parentheses inside quoted strings are ignored, as in `splitTop`.
 */
function unwrap(expr) {
  let e = expr.trim().replace(/^\$\{\{([\s\S]*)\}\}$/, '$1').trim();
  for (;;) {
    if (!e.startsWith('(') || !e.endsWith(')')) return e;
    let depth = 0;
    let quote = false;
    for (let i = 0; i < e.length; i += 1) {
      if (e[i] === "'") quote = !quote;
      if (quote) continue;
      if (e[i] === '(') depth += 1;
      else if (e[i] === ')') depth -= 1;
      if (depth === 0 && i < e.length - 1) return e;
    }
    e = e.slice(1, -1).trim();
  }
}

/** Split `expr` on a top-level operator (outside parentheses and quotes). */
function splitTop(expr, op) {
  const parts = [];
  let depth = 0;
  let quote = false;
  let start = 0;
  for (let i = 0; i < expr.length; i += 1) {
    const c = expr[i];
    if (c === "'") quote = !quote;
    if (quote) continue;
    if (c === '(') depth += 1;
    else if (c === ')') depth -= 1;
    else if (depth === 0 && expr.startsWith(op, i)) {
      parts.push(expr.slice(start, i));
      start = i + op.length;
      i += op.length - 1;
    }
  }
  parts.push(expr.slice(start));
  return parts;
}

/**
 * True only when `needs.<gate>.result == 'success'` is a mandatory top-level
 * conjunct of `cond`, so no execution path (an `||` branch, a negation) can
 * run the job without the gate having succeeded. Fails closed: any other
 * shape, including a top-level `||`, is rejected.
 */
export function requiresSuccess(cond, gate) {
  const e = unwrap(cond);
  // Interpolation delimiters left after unwrapping mean a mixed
  // template/literal condition (`${{ always() }} && ...`), whose literal text
  // makes the whole condition truthy: reject it.
  if (/\$\{\{|\}\}/.test(e)) return false;
  if (splitTop(e, '||').length > 1) return false;
  const want = new RegExp(`^needs\\.${gate}\\.result\\s*==\\s*'success'$|^'success'\\s*==\\s*needs\\.${gate}\\.result$`);
  return splitTop(e, '&&').some((c) => want.test(unwrap(c)));
}

/** The manual check, the one workflow that may choose report mode via its dispatch input. */
const MANUAL_CHECK_WORKFLOW = 'security-gate-check.yml';
const MANUAL_CHECK_MODE = "${{ inputs.mode || 'report' }}";

/** Violations of the gate call itself. */
export function gateCallViolations(doc, id, job, file = '') {
  const why = [];
  const manualCheck = file.split('/').pop() === MANUAL_CHECK_WORKFLOW;
  const w = job.with ?? {};
  // Enforce since #2682: a publish must not silently fall back to report mode.
  // Only the manual check (security-gate-check.yml) may pick report, via its input.
  const allowed = manualCheck ? ['enforce', MANUAL_CHECK_MODE] : ['enforce'];
  if (!allowed.includes(w.mode)) why.push(`${id}: \`with.mode\` must be enforce (or the manual check's dispatch input) (got ${JSON.stringify(w.mode)})`);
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
  for (const id of gates) why.push(...gateCallViolations(doc, id, jobs[id], file).map((w) => `${file}:${w}`));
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
      const required = direct.some((g) => requiresSuccess(cond, g));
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
