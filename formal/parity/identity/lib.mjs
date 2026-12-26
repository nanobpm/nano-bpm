// Differential identity and authorization harness: the pure parts
// (https://github.com/nanobpm/nano-bpm/issues/2707).
//
// One scenario is played against a backend (Nano or a real Camunda 8.9+) over
// the v2 REST API. Every step's status code and response body is recorded,
// NORMALISED (keys and timestamps replaced by stable placeholders), and the two
// backends' records are compared step by step. Nothing here talks to the
// network except `playScenario`, which takes an injected `fetch`.

/** Placeholder for an ISO-8601 timestamp. */
import { realpathSync } from 'node:fs';
import { fileURLToPath, pathToFileURL } from 'node:url';
export const TS = '<timestamp>';

const ISO_TS = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})$/;
// Zeebe keys are 64-bit integers, serialised as strings in the v2 API (and as
// numbers by older clients). 13+ digits never collides with the small numbers
// a scenario asserts on (status codes, counts, versions).
const KEY_STRING = /^\d{13,20}$/;

/** True when `field` names a key-valued property (`processInstanceKey`, `key`). */
export function isKeyField(field) {
  return field === 'key' || /Key$/.test(field);
}

/**
 * Normalises one response body. Key values (by field name or by shape) become
 * `<key:N>`, numbered by first appearance across the whole scenario (`keys` is
 * shared between the steps of one run), so "the same key twice" still compares
 * equal to "the same key twice" while distinct keys stay distinct. Timestamps
 * become `<timestamp>`. Every occurrence of the run's unique suffix becomes
 * `<run>`. Object keys are sorted so field order never decides a comparison.
 */
export function normalise(value, ctx, field = '') {
  if (Array.isArray(value)) return value.map((v) => normalise(v, ctx, field));
  if (value && typeof value === 'object') {
    const out = {};
    for (const k of Object.keys(value).sort()) out[k] = normalise(value[k], ctx, k);
    return out;
  }
  if (typeof value === 'string') {
    if (ISO_TS.test(value)) return TS;
    if (KEY_STRING.test(value) || (isKeyField(field) && /^\d+$/.test(value))) return keyPlaceholder(value, ctx);
    return ctx.run ? value.split(ctx.run).join('<run>') : value;
  }
  if (typeof value === 'number' && isKeyField(field) && Number.isInteger(value)) {
    return keyPlaceholder(String(value), ctx);
  }
  return value;
}

function keyPlaceholder(raw, ctx) {
  if (!ctx.keys.has(raw)) ctx.keys.set(raw, `<key:${ctx.keys.size + 1}>`);
  return ctx.keys.get(raw);
}

/** A fresh normalisation context for one scenario run. */
export function newContext(run) {
  return { run, keys: new Map(), vars: { run } };
}

/** Substitutes `${name}` in every string of `template` from `vars`. */
export function substitute(template, vars) {
  if (typeof template === 'string') {
    return template.replace(/\$\{(\w+)\}/g, (m, name) => {
      if (!(name in vars)) throw new Error(`unbound scenario variable \${${name}}`);
      return String(vars[name]);
    });
  }
  if (Array.isArray(template)) return template.map((t) => substitute(t, vars));
  if (template && typeof template === 'object') {
    const out = {};
    for (const [k, v] of Object.entries(template)) out[k] = substitute(v, vars);
    return out;
  }
  return template;
}

/** Reads a dotted path (`items.0.userKey`) out of a parsed body. */
export function pick(body, path) {
  let cur = body;
  for (const part of path.split('.')) {
    if (cur == null) return undefined;
    cur = cur[part];
  }
  return cur;
}

/**
 * Structural diff of two normalised records. Returns a list of
 * `{ path, nano, camunda }`; empty means identical.
 */
export function diff(nano, camunda, path = '$') {
  if (Object.is(nano, camunda)) return [];
  const bothObjects = nano && camunda && typeof nano === 'object' && typeof camunda === 'object';
  if (!bothObjects || Array.isArray(nano) !== Array.isArray(camunda)) return [{ path, nano, camunda }];
  const out = [];
  const keys = new Set([...Object.keys(nano), ...Object.keys(camunda)]);
  for (const k of [...keys].sort()) {
    out.push(...diff(nano[k], camunda[k], Array.isArray(nano) ? `${path}[${k}]` : `${path}.${k}`));
  }
  return out;
}

/** Basic-auth header for a scenario actor (`null` = unauthenticated). */
export function authHeader(actor, actors) {
  if (actor === 'anonymous') return {};
  const cred = actors[actor];
  if (!cred) throw new Error(`unknown scenario actor '${actor}'`);
  const token = Buffer.from(`${cred.username}:${cred.password}`).toString('base64');
  return { authorization: `Basic ${token}` };
}

/**
 * Plays one scenario against one backend. `backend` is
 * `{ name, baseUrl, fetch }`; `actors` maps actor names to credentials (with
 * `${run}` substituted). Each step's record is
 * `{ step, status, body }` (normalised); setup steps (`compare: false`) are
 * played but recorded only when they fail their `expect` (or a `save` finds no
 * value), which is a scenario defect on that backend, never a parity verdict;
 * the scenario stops at the first such failure.
 *
 * No retries: a step that needs the read model to catch up says so with
 * `until` (a bounded poll on a *condition*, not a retry of a failure).
 */
export async function playScenario(scenario, backend, { run, actors, bpmn, pollMs = 250, pollLimit = 40, requestTimeoutMs = DEFAULT_REQUEST_TIMEOUT_MS }) {
  const ctx = newContext(run);
  const records = [];
  const setupFailures = [];
  // A request that errors or misses its deadline (`requestTimeoutMs`, covering
  // the response body too) ends the scenario on this backend. It is reported,
  // never retried, and never blocks the rest of the run.
  const requestErrors = [];
  const resolvedActors = substitute(actors, ctx.vars);
  for (let i = 0; i < scenario.steps.length; i++) {
    const step = scenario.steps[i];
    const label = step.name ?? `${step.method} ${step.path}`;
    const url = backend.baseUrl.replace(/\/$/, '') + substitute(step.path, ctx.vars);
    const init = {
      method: step.method,
      headers: { accept: 'application/json', ...authHeader(step.as ?? 'admin', resolvedActors) },
    };
    if (step.deploy) {
      // Multipart deployment of the step's BPMN (`step.bpmn`, else
      // `scenario.bpmn`, else the `bpmn` option) — fetch sets the multipart
      // content-type itself.
      const form = new FormData();
      const xml = substitute(step.bpmn ?? scenario.bpmn ?? bpmn, ctx.vars);
      form.append('resources', new Blob([xml], { type: 'application/xml' }), `identity-parity-${run}.bpmn`);
      init.body = form;
    } else if (step.body !== undefined) {
      init.headers['content-type'] = 'application/json';
      init.body = JSON.stringify(substitute(step.body, ctx.vars));
    }
    let status;
    let body;
    let untilMet = !step.until;
    let unexpected = false;
    for (let attempt = 0; ; attempt++) {
      let text;
      try {
        const res = await backend.fetch(url, { ...init, signal: AbortSignal.timeout(requestTimeoutMs) });
        status = res.status;
        text = await res.text();
      } catch (err) {
        const timedOut = err?.name === 'TimeoutError' || err?.cause?.name === 'TimeoutError';
        requestErrors.push({
          step: label,
          problem: timedOut ? `request timed out after ${requestTimeoutMs} ms` : `request failed: ${err?.message ?? err}`,
          timedOut,
        });
        return { backend: backend.name, records, setupFailures, requestErrors };
      }
      try {
        body = text === '' ? null : JSON.parse(text);
      } catch {
        body = { nonJsonBody: text.slice(0, 200) };
      }
      untilMet = !step.until || untilHolds(step.until, status, body);
      // Poll only through a transitional response: the awaited status with
      // the condition not yet met, or 404 (not yet visible). Any other status
      // is a real backend error; a later success must not hide it.
      if (!untilMet && !pollableStatus(step.until, status)) {
        unexpected = true;
        break;
      }
      if (untilMet || attempt + 1 >= pollLimit) break;
      await new Promise((r) => setTimeout(r, pollMs));
    }
    // An unmet poll condition is a setup failure, never a silent pass on
    // whatever the last response happened to be.
    if (unexpected) {
      setupFailures.push({ step: label, problem: `unexpected status ${status} while polling until ${JSON.stringify(step.until)}`, status, body });
    } else if (!untilMet) {
      const prefix = step.indexed ? 'not indexed: ' : '';
      setupFailures.push({ step: label, problem: `${prefix}until ${JSON.stringify(step.until)} not met after ${pollLimit} polls`, status, body });
    }
    for (const [name, path] of Object.entries(step.save ?? {})) {
      const v = pick(body, path);
      if (v === undefined) setupFailures.push({ step: label, problem: `save ${name}: no value at ${path}`, status, body });
      else {
        ctx.vars[name] = v;
        // Register a saved key in the normalisation context now, so a later
        // response that echoes (or fails to echo) this exact key is compared
        // by its relation to the created resource, not just by first
        // appearance among the compared bodies.
        normalise(v, ctx, name);
      }
    }
    if (step.compare === false) {
      if (step.expect !== undefined && status !== step.expect) {
        setupFailures.push({ step: label, problem: `expected ${step.expect}, got ${status}`, body });
      }
    }
    // Later steps build on the setup; once it failed, the rest of the scenario
    // would only report consequences of that failure.
    if (setupFailures.length) break;
    if (step.compare === false) continue;
    records.push({ step: label, status, body: normalise(bodyView(body, step), ctx) });
  }
  return { backend: backend.name, records, setupFailures, requestErrors };
}

/** Per-request deadline (ms) when the caller sets none. */
export const DEFAULT_REQUEST_TIMEOUT_MS = 30000;

/** Statuses a bounded poll may wait through (see `playScenario`). */
export function pollableStatus(until, status) {
  return status === 404 || status === (until.status ?? 200);
}

function untilHolds(until, status, body) {
  if (until.status !== undefined && status !== until.status) return false;
  if (until.minItems !== undefined && !(Array.isArray(body?.items) && body.items.length >= until.minItems)) return false;
  return true;
}

// `fields` narrows a compared body to the named fields; a dotted name selects
// a nested field (for example `items` and `page.totalItems` of a search page,
// leaving out `page.endCursor`, an opaque backend-specific cursor).
// With `fields` set, the view is always an object, so an empty body and a JSON
// body without the selected fields compare equal (`fields: []` compares the
// status alone).
function bodyView(body, step) {
  if (!step.fields) return body;
  if (body == null || typeof body !== 'object' || Array.isArray(body)) return {};
  const out = {};
  for (const f of step.fields) {
    const parts = f.split('.');
    let src = body;
    let ok = true;
    for (const p of parts) {
      if (src == null || typeof src !== 'object' || !(p in src)) {
        ok = false;
        break;
      }
      src = src[p];
    }
    if (!ok) continue;
    let dst = out;
    for (const p of parts.slice(0, -1)) dst = dst[p] ??= {};
    dst[parts[parts.length - 1]] = src;
  }
  return out;
}

/**
 * Compares two scenario results. Returns
 * `{ ok, mismatches: [{ step, diffs }], setupFailures }`.
 */
export function compareResults(nano, camunda) {
  const mismatches = [];
  const n = Math.max(nano.records.length, camunda.records.length);
  for (let i = 0; i < n; i++) {
    const a = nano.records[i];
    const b = camunda.records[i];
    const diffs = diff(a && { status: a.status, body: a.body }, b && { status: b.status, body: b.body });
    if (diffs.length) mismatches.push({ step: (a ?? b).step, diffs });
  }
  const setupFailures = [
    ...nano.setupFailures.map((f) => ({ backend: 'nano', ...f })),
    ...camunda.setupFailures.map((f) => ({ backend: 'camunda', ...f })),
  ];
  return { ok: mismatches.length === 0 && setupFailures.length === 0, mismatches, setupFailures };
}

/** Validates the scenario registry; returns a list of problems (empty = ok). */
export function validateScenarios(scenarios, { coverage }) {
  const problems = [];
  const names = new Set();
  for (const s of scenarios) {
    if (!s.name || names.has(s.name)) problems.push(`duplicate or missing scenario name '${s.name}'`);
    names.add(s.name);
    if (!coverage.includes(s.covers)) problems.push(`${s.name}: covers '${s.covers}' is not a listed area`);
    if (!Array.isArray(s.steps) || s.steps.length === 0) problems.push(`${s.name}: no steps`);
    if (!s.steps?.some((st) => st.compare !== false)) problems.push(`${s.name}: no compared step`);
    if (s.pending) {
      if (!Array.isArray(s.pending.issues) || s.pending.issues.length === 0 || !s.pending.reason) {
        problems.push(`${s.name}: pending needs { issues: [N...], reason }`);
      }
    }
    for (const st of s.steps ?? []) {
      if (!['GET', 'POST', 'PUT', 'PATCH', 'DELETE'].includes(st.method)) problems.push(`${s.name}: bad method ${st.method}`);
      if (typeof st.path !== 'string' || !st.path.startsWith('/v2/')) problems.push(`${s.name}: path must start with /v2/`);
    }
  }
  for (const area of coverage) {
    if (!scenarios.some((s) => s.covers === area)) problems.push(`coverage area '${area}' has no scenario`);
  }
  return problems;
}

/**
 * True when the module at `moduleUrl` (its `import.meta.url`) is the script
 * node was started with. Compares real paths as file URLs, so a checkout path
 * with a space (URL-encoded as %20) or reached through a symlink still matches;
 * a naive `file://${argv[1]}` comparison fails open there (the script exits 0
 * without running).
 */
export function isEntryPoint(moduleUrl, argv1 = process.argv[1]) {
  if (!argv1) return false;
  let resolved;
  try {
    resolved = realpathSync(argv1);
  } catch {
    resolved = argv1;
  }
  let self;
  try {
    self = realpathSync(fileURLToPath(moduleUrl));
  } catch {
    return false;
  }
  return pathToFileURL(resolved).href === pathToFileURL(self).href;
}

/**
 * The `ALL` arrays of nano-server-net's authz.rs (`Action::ALL`,
 * `ResourceType::ALL`) as their SCREAMING_SNAKE_CASE serde names: the single
 * source of truth for start-nano.sh's "every permission" grant. Throws when an
 * array is missing or its length differs from the declared `[Self; N]`.
 */
export function authzEnums(source) {
  const read = (name) => {
    const block = new RegExp(`(?:pub )?enum ${name}\\b[\\s\\S]*?pub const ALL: \\[Self; (\\d+)\\] = \\[([\\s\\S]*?)\\];`).exec(source);
    if (!block) throw new Error(`authz.rs: no ${name}::ALL`);
    const names = [...block[2].matchAll(/Self::(\w+)/g)].map((m) => m[1].replace(/(?<!^)([A-Z])/g, '_$1').toUpperCase());
    if (names.length !== Number(block[1])) throw new Error(`authz.rs: ${name}::ALL has ${names.length} entries, declares ${block[1]}`);
    return names;
  };
  return { actions: read('Action'), resourceTypes: read('ResourceType') };
}
