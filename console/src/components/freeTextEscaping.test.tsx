import { test } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
// Imported through the `file:` dep symlink — see TraceTimeline.test.tsx for why.
import { TraceTimeline } from "../../node_modules/@nanobpm/process-explorer/src/TraceTimeline.tsx";
import type { TraceTimeFmt } from "../../node_modules/@nanobpm/process-explorer/src/TraceTimeline.tsx";
import { IncidentReason } from "../../node_modules/@nanobpm/process-explorer/src/IncidentReason.tsx";
import type { InstanceTrace } from "../../node_modules/@nanobpm/process-explorer/src/gen/types.gen.ts";

// #2918: the API accepts free text containing `<…>` (as Camunda does) — a
// failJob `errorMessage` like `GITHUB_TOKEN=<pat>`, a Java stack trace, or a
// hostile `<script>`. Safety is the console's job: every such value must be
// rendered as escaped text, never as markup.

const HOSTILE =
  '<script>alert("x")</script> java.util.List<String> at Foo.<init>';
const ESCAPED = "&lt;script&gt;";

const fmt: TraceTimeFmt = {
  duration: (n) => (n == null ? "—" : `${n}`),
  clock: (n) => `${n}`,
  origin: "0",
  now: () => 0,
};

const trace: InstanceTrace = {
  instanceKey: "1",
  processId: "p",
  version: null,
  businessId: null,
  tags: [],
  startedAt: 0,
  endedAt: 500,
  durationMs: 500,
  outcome: "incident",
  elements: [
    {
      elementId: "task",
      elementInstanceKey: "10",
      scope: "0",
      enteredAt: 50,
      exitedAt: 400,
      durationMs: 350,
      incidents: 1,
      job: {
        type: HOSTILE,
        worker: HOSTILE,
        createdAt: 100,
        activatedAt: 200,
        completedAt: null,
        waitMs: 200,
        queueMs: 100,
        serviceMs: 100,
        attempts: 1,
        failures: 1,
      },
    },
  ],
  incidents: [
    {
      elementId: "task",
      elementInstanceKey: "10",
      kind: "JobNoRetries",
      reason: HOSTILE,
      raisedAt: 300,
      resolvedAt: null,
    },
  ],
  path: [],
} as InstanceTrace;

test("incident reason renders a <script> error message as text", () => {
  const html = renderToStaticMarkup(
    createElement(IncidentReason, { reason: HOSTILE }),
  );
  assert.ok(!html.includes("<script"), html);
  assert.ok(html.includes(ESCAPED), html);
});

test("trace incident and job views render <script> free text as text", () => {
  const html = renderToStaticMarkup(
    createElement(TraceTimeline, { trace, fmt }),
  );
  assert.ok(!html.includes("<script"), html);
  assert.ok(html.includes(ESCAPED), html);
});

// Defect-class guard: raw-HTML injection is confined to the one sanitised
// markdown renderer; no other console/explorer component may bypass React's
// text escaping.
const RAW_HTML_ALLOWED = new Set([
  "console/src/components/MarkdownPreview.tsx",
]);

function sources(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    if (name === "node_modules" || name === "gen" || name === "gen-c8")
      continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) sources(p, out);
    else if (/\.tsx?$/.test(name) && !/\.test\.tsx?$/.test(name)) out.push(p);
  }
  return out;
}

test("dangerouslySetInnerHTML is confined to the sanitised markdown renderer", () => {
  const root = join(import.meta.dirname, "../../..");
  const offenders = [
    join(root, "console/src"),
    join(root, "process-explorer/src"),
  ]
    .flatMap((d) => sources(d))
    .filter((p) => /dangerouslySetInnerHTML\s*=/.test(readFileSync(p, "utf8")))
    .map((p) => relative(root, p))
    .filter((p) => !RAW_HTML_ALLOWED.has(p));
  assert.deepEqual(offenders, []);
});
