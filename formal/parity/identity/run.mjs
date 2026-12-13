#!/usr/bin/env node
// CLI for the differential identity/authorization harness
// (https://github.com/nanobpm/nano-bpm/issues/2707). See README.md.
//
//   CAMUNDA_REST_ADDRESS=http://localhost:8080 NANO_REST_ADDRESS=http://localhost:8090 \
//     node formal/parity/identity/run.mjs --backend both --require
//
// Flags:
//   --backend both|camunda|nano   which backends to play (default both)
//   --require                     an unreachable backend fails the run instead of skipping
//   --include-pending             also play pending scenarios on Nano and report
//                                 which already match (never fails on them)
//   --scenario NAME               only this scenario (repeatable)
//   --out FILE                    write the full JSON report to FILE
// Env: CAMUNDA_REST_ADDRESS, NANO_REST_ADDRESS, IDENTITY_ADMIN_USER (demo),
//      IDENTITY_ADMIN_PASSWORD (demo).
import { writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';

import { compareResults, isEntryPoint, playScenario, TransportError, validateScenarios } from './lib.mjs';
import { BPMN, COVERAGE, SCENARIOS } from './scenarios.mjs';

export function actorsFor(env) {
  return {
    admin: { username: env.IDENTITY_ADMIN_USER ?? 'demo', password: env.IDENTITY_ADMIN_PASSWORD ?? 'demo' },
    alice: { username: 'alice-${run}', password: 'alice-pw-${run}' },
  };
}

async function reachable(baseUrl, fetchImpl) {
  try {
    // Any HTTP answer (even 401) proves the backend is up.
    await fetchImpl(`${baseUrl.replace(/\/$/, '')}/v2/topology`, { method: 'GET' });
    return true;
  } catch {
    return false;
  }
}

/**
 * Runs the harness. Returns `{ exitCode, report }`; `log` receives one line per
 * verdict. Pure apart from the injected `fetchImpl` / `log`, so the tests drive
 * it against in-process HTTP servers.
 */
export async function main({ argv, env, fetchImpl = fetch, log = console.log, scenarios = SCENARIOS, runId }) {
  const { values } = parseArgs({
    args: argv,
    options: {
      backend: { type: 'string', default: 'both' },
      require: { type: 'boolean', default: false },
      'include-pending': { type: 'boolean', default: false },
      scenario: { type: 'string', multiple: true },
      out: { type: 'string' },
    },
  });
  if (!['both', 'camunda', 'nano'].includes(values.backend)) throw new Error(`bad --backend ${values.backend}`);

  const problems = validateScenarios(scenarios, { coverage: COVERAGE });
  if (problems.length) {
    for (const p of problems) log(`INVALID ${p}`);
    return { exitCode: 2, report: { problems } };
  }

  const want = (name) => values.backend === 'both' || values.backend === name;
  const backends = {};
  let exitCode = 0;
  for (const [name, envVar] of [['camunda', 'CAMUNDA_REST_ADDRESS'], ['nano', 'NANO_REST_ADDRESS']]) {
    if (!want(name)) continue;
    const baseUrl = env[envVar];
    if (baseUrl && (await reachable(baseUrl, fetchImpl))) {
      backends[name] = { name, baseUrl, fetch: fetchImpl };
    } else if (values.require) {
      log(`FAIL ${name}: ${envVar} ${baseUrl ? `(${baseUrl}) unreachable` : 'unset'}`);
      exitCode = 1;
    } else {
      log(`SKIP ${name}: ${envVar} ${baseUrl ? 'unreachable' : 'unset'}`);
    }
  }
  if (exitCode) return { exitCode, report: {} };

  const unknown = (values.scenario ?? []).filter((n) => !scenarios.some((s) => s.name === n));
  if (unknown.length) {
    for (const n of unknown) log(`INVALID unknown --scenario ${n}`);
    return { exitCode: 2, report: { problems: unknown.map((n) => `unknown scenario ${n}`) } };
  }
  const selected = values.scenario?.length ? scenarios.filter((s) => values.scenario.includes(s.name)) : scenarios;
  const base = runId ?? `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 6)}`;
  const report = { run: base, scenarios: [] };
  const actors = actorsFor(env);
  for (const [i, scenario] of selected.entries()) {
    // A fresh suffix per scenario keeps their entities apart on a shared backend.
    const run = `${base}${i}`;
    const opts = { run, actors, bpmn: BPMN };
    const entry = { name: scenario.name, pending: scenario.pending ?? null };
    const playNano = backends.nano && (!scenario.pending || values['include-pending']);
    const camunda = backends.camunda ? await playIsolated(scenario, backends.camunda, opts) : null;
    const nano = playNano ? await playIsolated(scenario, backends.nano, opts) : null;
    entry.camunda = camunda;
    entry.nano = nano;
    const pendingNote = scenario.pending
      ? ` (pending on ${scenario.pending.issues.map((n) => `https://github.com/nanobpm/nano-bpm/issues/${n}`).join(', ')})`
      : '';

    // A transport error (connection refused/reset, DNS, …) belongs to this
    // scenario on that backend only: report it and go on with the next one.
    // On a pending scenario's Nano side it is informational, like any other
    // pending difference; anywhere else it fails the run (after the run ends).
    const transport = [camunda, nano].filter((r) => r?.transportError);
    if (camunda?.setupFailures.length) {
      // A setup step failing on Camunda means the scenario is wrong about the
      // reference: always a failure, pending or not, and it takes precedence
      // over a Nano transport error in the same scenario.
      exitCode = 1;
      entry.verdict = 'scenario-invalid-on-camunda';
      log(`FAIL ${scenario.name}: setup failed on Camunda: ${JSON.stringify(camunda.setupFailures)}`);
    } else if (transport.length) {
      const nanoOnlyPending = scenario.pending && transport.every((r) => r === nano);
      const where = transport.map((r) => `${r === nano ? 'Nano' : 'Camunda'} (${r.transportError})`).join(', ');
      if (nanoOnlyPending) {
        entry.verdict = 'pending-transport-error';
        log(`PENDING ${scenario.name}: transport error on ${where}${pendingNote}`);
      } else {
        exitCode = 1;
        entry.verdict = 'transport-error';
        log(`FAIL ${scenario.name}: transport error on ${where}`);
      }
    } else if (camunda && nano) {
      const cmp = compareResults(nano, camunda);
      entry.comparison = cmp;
      if (scenario.pending) {
        entry.verdict = cmp.ok ? 'pending-now-matches' : 'pending-differs';
        log(cmp.ok ? `READY ${scenario.name}: matches Camunda — drop \`pending\`${pendingNote}` : `PENDING ${scenario.name}: differs${pendingNote}`);
      } else if (cmp.ok) {
        entry.verdict = 'match';
        log(`PASS ${scenario.name}`);
      } else {
        exitCode = 1;
        entry.verdict = 'mismatch';
        log(`FAIL ${scenario.name}: ${JSON.stringify({ mismatches: cmp.mismatches, setupFailures: cmp.setupFailures })}`);
      }
    } else if (nano?.setupFailures.length && !scenario.pending) {
      exitCode = 1;
      entry.verdict = 'setup-failed-on-nano';
      log(`FAIL ${scenario.name}: setup failed on Nano: ${JSON.stringify(nano.setupFailures)}`);
    } else {
      entry.verdict = scenario.pending && camunda ? 'pending-camunda-only' : 'single-backend';
      log(`${scenario.pending ? 'PENDING' : 'RAN'} ${scenario.name}: ${camunda ? 'camunda' : 'nano'} only${pendingNote}`);
    }
    report.scenarios.push(entry);
  }
  if (values.out) writeFileSync(values.out, `${JSON.stringify(report, null, 2)}\n`);
  return { exitCode, report };
}

/**
 * Plays a scenario, turning a thrown transport error (fetch rejected) into a
 * `transportError` on the result instead of aborting the whole run. Any other
 * throw is a runner defect and is rethrown, so it can never pass as transport.
 */
async function playIsolated(scenario, backend, opts) {
  try {
    return await playScenario(scenario, backend, opts);
  } catch (err) {
    if (!(err instanceof TransportError)) throw err;
    const fetchErr = err.cause;
    const cause = fetchErr?.cause?.code ?? fetchErr?.cause?.message;
    return { backend: backend.name, records: [], setupFailures: [], transportError: `${err.message}${cause ? ` (${cause})` : ''}` };
  }
}

if (isEntryPoint(import.meta.url)) {
  const { exitCode } = await main({ argv: process.argv.slice(2), env: process.env });
  process.exit(exitCode);
}
