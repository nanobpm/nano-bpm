// Compilable source of the nanobpm.io "agents plan the work" example.
//
// The `flow` region between the //#region / //#endregion markers below is
// extracted VERBATIM by website/build.mjs and rendered on the landing page, so
// what visitors see is exactly this code. It is type-checked against the
// published `@nanobpm/nano-agent-graph-engine` in CI (the "website snippet
// (typecheck)" job), so the example can never drift from the real API.

//#region flow
import { defineFlow, defineForms, sh } from "@nanobpm/nano-agent-graph-engine";

// "Fix these two issues. Once both have merged and published, integrate them
// into the app. When that has merged and published, run the performance
// regression test on GCP." An agent wrote this plan; the engine runs it.
export const ship = defineFlow("ship", (w) => {
  // Two components, fixed in parallel. Each agent fixes its issue, opens a PR,
  // gets it through review and merges it. Then its branch waits, durably, for
  // that package's release: for hours, or over a weekend.
  w.parallel([
    (a) => {
      a.task("fix-parser", { jobType: "senior:feature" });
      a.signal("parser-published", { correlationKey: "parserIssue" });
    },
    (b) => {
      b.task("fix-renderer", { jobType: "senior:feature" });
      b.signal("renderer-published", { correlationKey: "rendererIssue" });
    },
  ]);

  // Only when BOTH have shipped: integrate them into the app, and wait for its release.
  w.loop((l) => {
    l.task("integrate", { jobType: "senior:feature" });
    l.signal("app-published", { correlationKey: "appIssue" });

    // A script step: the real benchmark, on real machines.
    l.run("perf-test", async () => {
      const out = await sh("./perf/regression.sh --cloud gcp --baseline last-release");
      return JSON.parse(out.stdout) as { regressed: boolean; report: string };
    });

    // A regression goes to a person, not back into a prompt.
    l.branch("regressed", {
      then: (r) => {
        r.human("review-regression", { form: "regression" });
        r.switch("decision", { ship: (d) => d.break(), default: (d) => d.continue() });
      },
      else: (r) => r.break(),
    });
  });
});

// The form a person answers when the performance test regresses.
export const forms = defineForms({
  regression: {
    title: "The performance test regressed",
    description: "{{report}}",
    fields: {
      decision: { type: "string", enum: ["fix", "ship"] },
      guidance: { type: "string", title: "Guidance for the integration agent" },
    },
    required: ["decision"],
  },
});
//#endregion flow
