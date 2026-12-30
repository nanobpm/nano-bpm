// The canonical manifest `api` binding reader (ADR 0058 / 0059) — `node --test`.
// The cases are those of urban's own binding.test.ts, so the rule is pinned to
// the runtime's behaviour.
import { test } from "node:test";
import assert from "node:assert/strict";
import { DEFAULT_API_DIR, DEFAULT_API_SPEC, readApiBinding } from "../src/api-binding.ts";

test("the conventions are openapi.yaml and operations/", () => {
  assert.equal(DEFAULT_API_SPEC, "openapi.yaml");
  assert.equal(DEFAULT_API_DIR, "operations");
});

test("enabled:true defaults spec to the conventional openapi.yaml", () => {
  assert.deepEqual(readApiBinding({ api: { enabled: true } }), {
    spec: "openapi.yaml",
    dir: undefined,
    validateResponses: undefined,
    eject: false,
    docs: true,
  });
  assert.equal(readApiBinding({ api: { enabled: true, spec: "  " } })?.spec, DEFAULT_API_SPEC);
});

test("an explicit spec wins, with or without enabled, and is trimmed", () => {
  assert.equal(readApiBinding({ api: { spec: " openapi.json " } })?.spec, "openapi.json");
  assert.equal(readApiBinding({ api: { enabled: true, spec: "api/spec.yaml" } })?.spec, "api/spec.yaml");
});

test("enabled:false turns the surface off even when a spec is declared", () => {
  assert.equal(readApiBinding({ api: { enabled: false, spec: "openapi.yaml" } }), undefined);
});

test("a block with neither enabled:true nor a spec declares no surface", () => {
  for (const api of [{}, { spec: "  " }, { enabled: "yes" }, null, "openapi.yaml"]) {
    assert.equal(readApiBinding({ api }), undefined, JSON.stringify(api));
  }
  assert.equal(readApiBinding({}), undefined);
  assert.equal(readApiBinding(null), undefined);
  assert.equal(readApiBinding(undefined), undefined);
});

test("the other keys are normalised as the runtime does", () => {
  const read = (api) => readApiBinding({ api: { enabled: true, ...api } });
  assert.equal(read({ dir: " ops " })?.dir, "ops");
  assert.equal(read({ dir: " " })?.dir, undefined);
  assert.equal(read({ validateResponses: "always" })?.validateResponses, "always");
  assert.equal(read({ validateResponses: "sometimes" })?.validateResponses, undefined);
  assert.equal(read({ eject: true })?.eject, true);
  assert.equal(read({ docs: false })?.docs, false);
  assert.equal(read({ docs: " /docs " })?.docs, "/docs");
});
