// Every demo scenario must run to completion on the real wasm engine (#2689).
//
// The page drives each scenario with scripted agents, people and webhooks; the
// engine underneath is real. A scenario whose script no longer matches its BPMN
// (a renamed step, a signal nobody publishes, an answer for the wrong user task)
// would stall silently in the browser, and nothing else catches that: the
// snippet drift guard (website/demo-flows.test.mjs) only checks that the BPMN
// matches the snippet. This runs each scenario headless, through the same
// `drive()` the page calls, and fails if any does not complete.
//
//   npm test   (in website/demo, after npm ci)
//
// scenarios.ts imports BPMN with Vite's `?raw`, so it is loaded through Vite's
// SSR module loader rather than plain Node.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { createBojtosSession, dispatchRound } from "@nanobpm/bojtos-kit";
import { createServer } from "vite";

const here = dirname(fileURLToPath(import.meta.url));
// The lean engine the page loads (the package's "." entry is lean/nanobpmn_engine.js).
// Resolved from bojtos-kit, not from here: the kit may carry its own nested
// engine-wasm, and the binary must come from the same copy as the kit's JS glue.
const requireFromKit = createRequire(import.meta.resolve("@nanobpm/bojtos-kit"));
const wasm = readFileSync(join(dirname(requireFromKit.resolve("@nanobpm/engine-wasm")), "nanobpmn_engine_bg.wasm"));

const vite = await createServer({ root: here, logLevel: "silent", server: { middlewareMode: true }, appType: "custom" });
const { SCENARIOS } = await vite.ssrLoadModule("/src/scenarios.ts");
const { delivery } = await vite.ssrLoadModule("/src/delivery.ts");

test.after(() => vite.close());

/** The subset of the React `BojtosControls` the scenario drivers use, over a headless session. */
function controls(session) {
  return {
    createInstance: (id, vars) => session.createInstance(id, vars),
    stepWorkers: async (workers) => dispatchRound(session, workers),
    completeUserTask: (key, vars) => session.completeUserTask(key, vars),
    correlateMessage: (name, key, vars) => session.correlateMessage(name, key, vars),
  };
}

test("there is at least one scenario", () => {
  assert.ok(SCENARIOS.length > 0);
});

for (const scenario of SCENARIOS) {
  test(`scenario "${scenario.id}" runs to completion on the wasm engine`, async () => {
    const session = await createBojtosSession({ wasm });
    const [processId] = session.deploy(scenario.bpmn).processIds;
    assert.ok(processId, `${scenario.id}: deployed no process`);
    const logs = [];
    await scenario.drive({
      bojtos: controls(session),
      processId,
      log: (kind, text) => logs.push({ kind, text }),
      noteVars: () => {},
      beat: async () => {},
      cancelled: () => false,
    });
    const last = logs.at(-1);
    assert.equal(
      last?.kind,
      "done",
      `${scenario.id} stalled. Its last log lines:\n${logs.slice(-6).map((l) => `  ${l.kind}: ${l.text}`).join("\n")}`,
    );
  });
}

for (const project of ['ship', 'review']) {
  for (const answer of ['fix', 'ship']) {
    test(`visitor delivers ${project} with decision ${answer}`, async () => {
      const session = await createBojtosSession({ wasm });
      try {
        const run = delivery(session, project);
        let frame = run.state();
        assert.deepEqual(frame.jobs.map(j => j.elementId).sort(),
          project === 'ship' ? ['fix-parser', 'fix-renderer'] : ['changeset']);
        let asked = 0;
        while (!frame.done) {
          if (frame.waiting || frame.active.some(id => id.endsWith('-published'))) {
            assert.equal(frame.jobs.length, 0);
          }
          if (frame.active.includes('review-lens')) assert.equal(frame.jobs.length, 4);
          if (frame.waiting) asked++;
          frame = await run.advance(frame.waiting ? answer : undefined);
        }
        assert.equal(asked, 1);
        assert.equal(frame.accepted, answer === 'ship');
        const repeated = project === 'ship' ? 'within 2%' : 'nothing left to fix';
        assert.equal(frame.events.some(e => e.includes(repeated)), answer === 'fix');
      } finally { session.free(); }
    });
  }
}

for (const decision of ['upload', 'save']) {
  test(`video review: revise, then ${decision} on the same instance`, async () => {
    const session = await createBojtosSession({ wasm });
    try {
      const run = delivery(session, 'publish-video');
      let frame = run.state();
      const reachReview = async () => {
        while (!frame.waiting && !frame.done) frame = await run.advance();
        assert.ok(frame.waiting);
        assert.ok(frame.active.includes('review'));
      };
      await reachReview();
      assert.ok(frame.events.some(e => e.includes('Check failed')));
      const first = frame.draft.title;
      frame = await run.advance({decision:'redo', feedback:'Lead with the live demo', thumbnail:'none'});
      assert.ok(frame.active.includes('describe'));
      await reachReview();
      assert.notEqual(frame.draft.title, first);
      frame = await run.advance({decision, thumbnail:'3'});
      assert.ok(frame.active.includes(decision));
      frame = await run.advance();
      assert.equal(frame.done, true);
      assert.equal(frame.seen.includes(decision === 'save' ? 'upload' : 'save'), false);
    } finally { session.free(); }
  });
}
