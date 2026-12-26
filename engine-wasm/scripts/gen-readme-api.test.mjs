// Tests for the engine-wasm README API generator (#1899).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { BEGIN, END, OPERATION_ALIASES, generate, mdCell, parseExports, parseSpec, render, splice } from "./gen-readme-api.mjs";

const LIB = `
#[wasm_bindgen]
impl TestEngine {
    /// Make one. Extra detail.
    #[wasm_bindgen(constructor)]
    pub fn new() -> TestEngine {
        TestEngine { x: "}" }
    }

    /// Complete a job.
    #[wasm_bindgen(js_name = completeJob)]
    pub fn complete_job(
        &mut self,
        job_key: &str,
        lease_token: Option<String>,
    ) -> Result<String, JsValue> {
        todo!()
    }

    fn private_helper(&self) {}
}

impl TestEngine {
    pub fn not_exported(&self) {}
}

#[cfg(feature = "read-model")]
#[wasm_bindgen]
impl TestEngine {
    /// Get a form.
    #[wasm_bindgen(js_name = getFormByKey)]
    pub fn get_form_by_key(&self, form_key: &str) -> Result<String, JsValue> {
        todo!()
    }
}
`;

const SPEC = `paths:
  /jobs/{jobKey}/completion:
    post:
      operationId: completeJob
      requestBody:
        content:
          application/json:
            schema:
              $ref: '#/components/schemas/JobCompletionRequest'
      responses:
        "204":
          description: ok
        "404":
          content:
            application/problem+json:
              schema:
                $ref: 'problem-detail.yaml#/components/schemas/ProblemDetail'
  /forms/{formKey}:
    get:
      operationId: getFormByKey
      responses:
        "200":
          content:
            application/json:
              schema:
                $ref: 'form-models.yaml#/components/schemas/FormResult'
components:
  schemas:
    X:
      operationId: notAnOperation
`;

test("parses only #[wasm_bindgen] impl blocks, with feature gating", () => {
  const m = parseExports(LIB);
  assert.deepEqual(
    m.map((x) => [x.jsName, x.kind, x.readModel]),
    [
      ["new", "constructor", false],
      ["completeJob", "method", false],
      ["getFormByKey", "method", true],
    ],
  );
  assert.deepEqual(m[1].params, [
    { name: "jobKey", type: "string" },
    { name: "leaseToken", type: "string?" },
  ]);
  assert.equal(m[0].summary, "Make one.");
});

test("spec index takes the success response only, never an error schema", () => {
  const ops = parseSpec([["jobs.yaml", SPEC]]);
  assert.deepEqual(ops.get("completeJob").request, { ref: "JobCompletionRequest" });
  assert.equal(ops.get("completeJob").response, null);
  assert.deepEqual(ops.get("getFormByKey").response, { ref: "FormResult" });
  assert.equal(ops.get("getFormByKey").method, "GET");
  assert.equal(ops.has("notAnOperation"), false);
});

test("an inline request schema is recorded, never collapsed into an absent body", () => {
  const ops = parseSpec([["deployments.yaml", `paths:
  /deployments:
    post:
      operationId: createDeployment
      requestBody:
        required: true
        content:
          multipart/form-data:
            schema:
              type: object
      responses:
        "200":
          content:
            application/json:
              schema:
                type: object
`]]);
  assert.deepEqual(ops.get("createDeployment").request, { inline: "multipart/form-data" });
  assert.deepEqual(ops.get("createDeployment").response, { inline: "application/json" });
  const row = render([{ jsName: "createDeployment", kind: "method", params: [], returns: "void", summary: "", readModel: false }], ops);
  assert.match(row, /inline `multipart\/form-data` schema/);
});

test("an alias to an unknown operationId fails loudly", () => {
  const ops = parseSpec([["jobs.yaml", SPEC]]);
  assert.throws(() => render([{ jsName: "deploy", kind: "method", params: [], returns: "void", summary: "", readModel: false }], ops), /unknown operationId/);
});

test("every alias target exists in the real spec, and the README is current", () => {
  const section = generate();
  for (const [method, opId] of Object.entries(OPERATION_ALIASES)) {
    assert.match(section, new RegExp(`\\[\`${opId}\`\\]`), `${method} -> ${opId}`);
  }
  const readme = readFileSync(new URL("../README.md", import.meta.url), "utf8");
  assert.equal(splice(readme, section), readme, "README API section is stale; run gen-readme-api.mjs");
});

test("splice requires markers", () => {
  assert.throws(() => splice("no markers", "x"), /markers/);
  assert.equal(splice(`a${BEGIN}old${END}b`, "NEW"), "aNEWb");
});

test("firstSentence keeps code spans and abbreviations intact", async () => {
  const { firstSentence } = await import("./gen-readme-api.mjs");
  assert.equal(firstSentence("Patch `name?` and `tags?` fields. More."), "Patch `name?` and `tags?` fields.");
  assert.equal(firstSentence("Deploy a resource (e.g. a BPMN file). Next."), "Deploy a resource (e.g. a BPMN file).");
  assert.equal(firstSentence("Plain i.e. text, etc. done! Tail"), "Plain i.e. text, etc. done!");
  assert.equal(firstSentence("No terminator"), "No terminator");
});

test("a lean @deprecated method names its replacing route in the summary (#2046)", () => {
  const src = [
    "#[cfg(not(feature = \"read-model\"))]",
    "#[wasm_bindgen]",
    "impl TestEngine {",
    "    /// Cancel an instance.",
    "    ///",
    "    /// @deprecated Use `handle(\"POST\", \"/process-instances/{key}/cancellation\", …)` — the route.",
    "    #[wasm_bindgen(js_name = cancelInstance)]",
    "    pub fn cancel_instance(&mut self, key: &str) -> Result<String, JsValue> {",
    "        todo!()",
    "    }",
    "}",
  ].join("\n");
  const [m] = parseExports(src);
  assert.equal(m.readModel, false);
  assert.match(m.summary, /^\*\*Deprecated\*\* \(Use `handle\("POST", "\/process-instances\/\{key\}\/cancellation", …\)`\)\. Cancel an instance\.$/);
  const [f] = parseExports(src.replace(/^#\[cfg.*\n/, ""), { allReadModel: true });
  assert.equal(f.readModel, true);
});

// CodeQL js/incomplete-sanitization (nanobpm/nano-bpm#2679): a backslash right
// before a pipe must not survive as an escape that re-opens the cell boundary.
test("mdCell escapes backslashes as well as pipes", () => {
  assert.equal(mdCell("a|b"), "a\\|b");
  assert.equal(mdCell("a\\|b"), "a\\\\\\|b");
  assert.equal(mdCell("c:\\x"), "c:\\\\x");
  // Every pipe in the output is escaped by an odd run of backslashes.
  for (const m of mdCell("x\\|\\\\|y").matchAll(/(\\*)\|/g)) assert.equal(m[1].length % 2, 1);
});
