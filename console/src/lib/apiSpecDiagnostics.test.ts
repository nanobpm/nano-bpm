import assert from "node:assert/strict";
import { test } from "node:test";
// The function `urban check` itself uses for an app's spec. It lives in the
// Node-only CLI, so the console cannot ship it, but this test can hold the
// console to it.
import { collectApiSpecIssues } from "../../node_modules/@nanobpm/urban/dist/cli.js";
import { checkSavedApiSpec } from "./apiSpecDiagnostics.ts";

const CLEAN = `openapi: 3.1.0
info: { title: Orders, version: "1.0" }
paths:
  /orders:
    get:
      operationId: listOrders
      responses:
        "200": { description: OK }
`;
const SPECS = {
  "YAML syntax error": "openapi: 3.1.0\npaths: [unclosed\n",
  "coherence finding": CLEAN.replace("      operationId: listOrders\n", ""),
  "structure finding": CLEAN.replace(', version: "1.0"', ""),
  "not an object": "- a\n- b\n",
  "clean spec": CLEAN,
};

const manifest = (api: unknown) => async () => JSON.stringify({ api });

for (const [name, text] of Object.entries(SPECS)) {
  test(`shows the same findings as urban check: ${name}`, async () => {
    const api = { enabled: true };
    const result = await checkSavedApiSpec("openapi.yaml", text, manifest(api));
    const expected = await collectApiSpecIssues({ api }, async () => text);
    assert.deepEqual(result, {
      status: "checked",
      findings: expected.map((i) => i.message),
    });
    assert.equal(expected.length === 0, name === "clean spec");
  });
}

test("reports each kind of finding by name", async () => {
  const findings = async (text: string) => {
    const r = await checkSavedApiSpec(
      "openapi.yaml",
      text,
      manifest({ enabled: true }),
    );
    return r?.status === "checked" ? r.findings.join("\n") : "";
  };
  assert.match(
    await findings(SPECS["YAML syntax error"]),
    /^unreadable OpenAPI spec: .*YAML parse error/,
  );
  assert.match(
    await findings(SPECS["coherence finding"]),
    /operationId.*\[[a-z-]+\]$/m,
  );
  assert.equal(await findings(SPECS["clean spec"]), "");
});

test("checks the spec the manifest names, however the path is written", async () => {
  for (const spec of ["api/spec.yaml", "./api/spec.yaml", "api\\spec.yaml"]) {
    const r = await checkSavedApiSpec(
      "api/spec.yaml",
      CLEAN,
      manifest({ spec }),
    );
    assert.equal(r?.status, "checked", spec);
  }
});

test("ignores files that are not the app's spec", async () => {
  const check = (path: string, api: unknown) =>
    checkSavedApiSpec(path, "[", manifest(api));
  assert.equal(await check("other.yaml", { enabled: true }), null);
  assert.equal(await check("openapi.yaml", { spec: "api.yaml" }), null);
  assert.equal(await check("openapi.yaml", { enabled: false }), null);
  assert.equal(await check("openapi.yaml", undefined), null);
  // No manifest: not an Urban app.
  assert.equal(
    await checkSavedApiSpec("openapi.yaml", "[", async () => null),
    null,
  );
});

test("says so when the manifest cannot be read or parsed", async () => {
  const unreadable = await checkSavedApiSpec(
    "openapi.yaml",
    CLEAN,
    async () => {
      throw new Error("HTTP 500");
    },
  );
  assert.deepEqual(unreadable, { status: "failed", reason: "HTTP 500" });
  const invalid = await checkSavedApiSpec(
    "openapi.yaml",
    CLEAN,
    async () => "{",
  );
  assert.equal(invalid?.status, "failed");
  // An unrelated source file stays quiet.
  assert.equal(await checkSavedApiSpec("main.ts", "", async () => "{"), null);
});
