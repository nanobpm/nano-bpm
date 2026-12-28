#!/usr/bin/env node
// CLI entry point for the two-backend parity runner (#1260).
//
//   node formal/parity/runtime/run.mjs [--backend nano|camunda|both] [--corpus DIR]
//                                      [--require-camunda]
//
// Behaviour:
//   * `nano`   — run every scenario against the nano `TestEngine` and check each
//     against its `expect` block (the always-on reference oracle). No runtime
//     needed; runs everywhere.
//   * `camunda`— run every scenario against a live Camunda 8 (v2 REST). Requires
//     `CAMUNDA_REST_ADDRESS`; SKIP-TOLERANT — if it is unset or the endpoint is
//     unreachable, the runner reports SKIPPED and exits 0 (the CI job stays
//     green for every sibling PR).
//   * `both`   — run each scenario against BOTH and assert the differential
//     oracle finds no difference on the fields both backends provide. Also
//     skip-tolerant on the Camunda side.
//   * `--require-camunda` turns the Camunda skip into a FAILURE. The daily
//     live-Camunda workflow (#1408) passes it, since a skip there would be a
//     green run that compared nothing.
//
// Exit non-zero on any expectation mismatch, cross-backend difference or scenario
// that could not be played (e.g. a refused deploy). A failing scenario does not
// stop the run: the rest still run and every failure is listed at the end
// (https://github.com/nanobpm/nano-bpm/issues/4815). There are NO retries: a nondeterministic scenario is a driver defect to root-cause.

import { readdirSync, statSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { NanoBackend } from "./nano-backend.mjs";
import { BackendCleanupError, CamundaBackend } from "./camunda-backend.mjs";
import { loadScenario, runScenario } from "./driver.mjs";
import { checkExpectations, diffObservations } from "./observation.mjs";

/**
 * Run `cleanup` (backend close: aborts in-flight creates, cancels running
 * instances, unpins the cluster-global Camunda clock) when the run is
 * interrupted, then exit with the conventional 128+signal code. Without this a
 * Ctrl-C or CI job timeout leaves the shared cluster clock pinned at epoch 0,
 * freezing timers for every other user of the cluster (#1260 review). SIGKILL
 * cannot be caught; the next parity run still self-heals because every
 * scenario resets the backend first.
 */
export function installSignalCleanup(cleanup, proc = process) {
  const codes = { SIGINT: 130, SIGTERM: 143 };
  let started = false;
  for (const [sig, code] of Object.entries(codes)) {
    proc.on(sig, () => {
      if (started) return;
      started = true;
      Promise.resolve()
        .then(cleanup)
        .catch((err) => console.error(`cleanup after ${sig} failed:`, err))
        .finally(() => proc.exit(code));
    });
  }
}

function parseArgs(argv) {
  const args = { backend: "nano", corpus: null };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--backend") args.backend = argv[++i];
    else if (a === "--corpus") args.corpus = argv[++i];
    else if (a === "--require-camunda") args.requireCamunda = true;
    else if (a.startsWith("--backend=")) args.backend = a.slice("--backend=".length);
    else if (a.startsWith("--corpus=")) args.corpus = a.slice("--corpus=".length);
    else throw new Error(`unknown argument: ${a}`);
  }
  if (!["nano", "camunda", "both"].includes(args.backend)) {
    throw new Error(`--backend must be nano|camunda|both, got ${args.backend}`);
  }
  if (args.requireCamunda && args.backend === "nano") {
    throw new Error("--require-camunda needs --backend camunda|both");
  }
  return args;
}

export function discoverScenarios(corpusDir) {
  return readdirSync(corpusDir)
    .map((name) => join(corpusDir, name))
    .filter((p) => {
      try {
        return statSync(join(p, "scenario.json")).isFile();
      } catch {
        return false;
      }
    })
    .sort()
    .map(loadScenario);
}

/**
 * Whether a scenario is eligible to run on `backend`. A scenario may restrict
 * itself via `backends` (the bounded-exhaustive corpus marks non-completing
 * cases `backends: ["nano"]`, #1246): the bare-gateway Camunda backend only
 * observes an instance through completion, so a non-completing scenario has no
 * Camunda observation and would time out in `awaitCompletion` even when both
 * engines behave correctly. A scenario with no `backends` field runs on every
 * backend. exhaustive.mjs's runtimePhase applies the same rule; this is the
 * shared runner's half of it.
 */
export function backendEligible(scenario, backend) {
  return !scenario.backends || scenario.backends.includes(backend);
}

/**
 * Play every scenario on the given backends (either may be null) and collect
 * the failures instead of stopping at the first one (#4815): a model one engine
 * refuses to deploy must not hide the result of every later scenario. The next
 * scenario's `reset()` cancels whatever a failed one left running.
 *
 * The exception is a `BackendCleanupError`: isolation is gone, e.g. because that
 * `reset()` could not confirm the instance was cancelled, so any later
 * observation could be wrong. The run stops there and the scenarios it did not
 * reach are returned in `notRun`.
 *
 * Returns `{ failures: [{ scenario, phase, summary }], notRun: [name] }`.
 */
export async function runScenarios(scenarios, { nano = null, camunda = null }, out = console) {
  const failures = [];
  const fail = (scenario, phase, summary, details) => {
    failures.push({ scenario: scenario.name, phase, summary });
    out.error(`FAIL ${scenario.name} [${phase}]`);
    for (const line of details) out.error(`  ${line}`);
  };
  // The observation, or null when the scenario could not be played.
  const play = async (backend, name, scenario) => {
    try {
      return await runScenario(backend, scenario);
    } catch (err) {
      const summary = String(err?.message ?? err);
      fail(scenario, name, summary, String(err?.stack ?? err).split("\n"));
      if (err instanceof BackendCleanupError) throw err;
      return null;
    }
  };

  for (const [index, scenario] of scenarios.entries()) {
    try {
      const nanoObs = nano && (await play(nano, "nano", scenario));
      if (nanoObs) {
        const check = checkExpectations(nanoObs, scenario.expect);
        if (check.ok) {
          out.log(`ok   ${scenario.name} [nano]`);
        } else {
          const details = check.mismatches.map((m) => JSON.stringify(m));
          fail(scenario, "nano expect", details.join("; "), details);
        }
      }

      if (!camunda) continue;
      // Honor the scenario's backend eligibility: a scenario marked
      // `backends: ["nano"]` (a non-completing bounded-exhaustive case,
      // #1246) has no Camunda observation — the bare-gateway backend only
      // observes an instance through completion, so running it would time out
      // in `awaitCompletion` even when both engines behave correctly. Skip it
      // here exactly as exhaustive.mjs's runtimePhase does.
      if (!backendEligible(scenario, "camunda")) {
        out.log(
          `skip ${scenario.name} [camunda] — scenario is backends: ${JSON.stringify(scenario.backends)}`,
        );
        continue;
      }
      const camundaObs = await play(camunda, "camunda", scenario);
      if (!camundaObs) continue;
      out.log(`ok   ${scenario.name} [camunda]`);

      if (!nanoObs) continue;
      const diff = diffObservations(nanoObs, camundaObs, nano.provides, camunda.provides);
      const fields = diff.comparedFields.join(", ");
      if (diff.ok) {
        out.log(`ok   ${scenario.name} [differential: ${fields}]`);
      } else {
        const details = diff.mismatches.map(
          (m) => `${m.field}: nano=${JSON.stringify(m.a)} camunda=${JSON.stringify(m.b)}`,
        );
        fail(scenario, `differential over ${fields}`, details.join("; "), details);
      }
    } catch (err) {
      if (!(err instanceof BackendCleanupError)) throw err;
      return { failures, notRun: scenarios.slice(index + 1).map((s) => s.name) };
    }
  }
  return { failures, notRun: [] };
}

function camundaFromEnv() {
  const address = process.env.CAMUNDA_REST_ADDRESS;
  if (!address) return null;
  return new CamundaBackend({
    address,
    token: process.env.CAMUNDA_AUTH_TOKEN,
    basicAuth: process.env.CAMUNDA_BASIC_AUTH,
  });
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  const corpusDir =
    args.corpus ?? fileURLToPath(new URL("./corpus", import.meta.url));
  const scenarios = discoverScenarios(corpusDir);
  if (scenarios.length === 0) {
    console.error(`no scenarios found under ${corpusDir}`);
    process.exit(1);
  }

  const wantNano = args.backend === "nano" || args.backend === "both";
  const wantCamunda = args.backend === "camunda" || args.backend === "both";

  const nano = wantNano ? await new NanoBackend().init() : null;

  // `--require-camunda` (the daily live-Camunda job, #1408): a skip would be a
  // green run that compared nothing, so an absent/unreachable runtime FAILS.
  const skipCamunda = (why) => {
    if (args.requireCamunda) {
      console.error(`Camunda backend required (--require-camunda), but ${why}.`);
      process.exit(1);
    }
  };

  let camunda = null;
  if (wantCamunda) {
    camunda = camundaFromEnv();
    if (!camunda) {
      skipCamunda("CAMUNDA_REST_ADDRESS is unset");
      console.log(
        "::notice::CAMUNDA_REST_ADDRESS unset — SKIPPING the Camunda 8 backend " +
          "(skip-tolerant). Provision a live Camunda 8 and set it to run the " +
          "differential.",
      );
      if (args.backend === "camunda") {
        console.log("SKIPPED: no Camunda runtime.");
        process.exit(0);
      }
    } else if (!(await camunda.ping())) {
      skipCamunda(`${process.env.CAMUNDA_REST_ADDRESS} is unreachable`);
      console.log(
        `::notice::Camunda REST at ${process.env.CAMUNDA_REST_ADDRESS} unreachable — ` +
          "SKIPPING the Camunda 8 backend (skip-tolerant).",
      );
      camunda = null;
      if (args.backend === "camunda") {
        console.log("SKIPPED: Camunda runtime unreachable.");
        process.exit(0);
      }
    }
  }

  installSignalCleanup(async () => {
    if (nano) await nano.close();
    if (camunda) await camunda.close();
  });

  try {
    const { failures, notRun } = await runScenarios(scenarios, { nano, camunda });
    if (failures.length > 0) {
      // Before the backends close: a failing close must not hide the list.
      console.error(`\n${failures.length} failure(s):`);
      for (const f of failures) console.error(`  ${f.scenario} [${f.phase}]: ${f.summary}`);
      if (notRun.length > 0) {
        console.error(`${notRun.length} scenario(s) not run: ${notRun.join(", ")}`);
      }
      process.exitCode = 1;
    } else {
      console.log(`\nAll ${scenarios.length} scenario(s) passed.`);
    }
  } finally {
    if (nano) await nano.close();
    if (camunda) await camunda.close();
  }
}

// Only run when invoked as the CLI entry point, not when imported (e.g. by the
// test suite, which reuses `discoverScenarios`).
if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
