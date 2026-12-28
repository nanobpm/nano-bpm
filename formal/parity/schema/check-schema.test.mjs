// Tests for the BPMN schema check (https://github.com/nanobpm/nano-bpm/issues/4815).
// Needs a JDK and the pinned model jars (downloaded on first use).
// Run with `node --test formal/parity/schema/*.test.mjs`.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { findModels } from "./check-schema.mjs";

const cli = fileURLToPath(new URL("./check-schema.mjs", import.meta.url));

const START = '<startEvent id="s" />';
const TASK = '<serviceTask id="t" />';
const NOTE = '<textAnnotation id="n"><text>note</text></textAnnotation>';
const LINK = '<association id="l" sourceRef="t" targetRef="n" />';
const process_ = (body) =>
  '<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL" targetNamespace="t">' +
  `<process id="p" isExecutable="true">${body}</process></definitions>`;
const adHoc = (body) => process_(`${START}<adHocSubProcess id="tools">${body}</adHocSubProcess>`);

function check(models) {
  const dir = mkdtempSync(join(tmpdir(), "bpmn-schema-"));
  try {
    for (const [name, xml] of Object.entries(models)) {
      mkdirSync(join(dir, name));
      writeFileSync(join(dir, name, "process.bpmn"), xml);
    }
    return spawnSync(process.execPath, [cli, dir], { encoding: "utf8" });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("models in schema order pass", () => {
  const run = check({
    process: process_(START + TASK + NOTE + LINK),
    adhoc: adHoc(TASK + NOTE + LINK),
  });
  assert.equal(run.status, 0, run.stderr);
  assert.match(run.stdout, /2 BPMN model\(s\) checked, 0 invalid/);
});

test("an artifact before a flow element fails, and every invalid model is listed", () => {
  const run = check({
    good: process_(START + TASK + NOTE + LINK),
    process: process_(START + NOTE + LINK + TASK),
    adhoc: adHoc(NOTE + LINK + TASK),
  });
  assert.equal(run.status, 1);
  assert.match(run.stderr, /FAIL .*\/process\/process\.bpmn\n.*serviceTask/);
  assert.match(run.stderr, /FAIL .*\/adhoc\/process\.bpmn\n.*serviceTask/);
  assert.doesNotMatch(run.stderr, /\/good\//);
  assert.match(run.stdout, /3 BPMN model\(s\) checked, 2 invalid/);
});

test("a directory without models fails instead of passing with nothing checked", () => {
  assert.equal(check({}).status, 1);
});

test("the default scope covers the parity corpus and the live fixtures", () => {
  const models = findModels(fileURLToPath(new URL("../..", import.meta.url)));
  for (const dir of ["parity/runtime/corpus/", "parity/runtime/live/", "traces/scenarios/"]) {
    assert.ok(models.some((m) => m.includes(dir)), `no model found under ${dir}`);
  }
});
