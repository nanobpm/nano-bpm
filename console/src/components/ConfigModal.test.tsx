import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { renderToStaticMarkup } from "react-dom/server";
import {
  ConfigModal,
  CREDENTIAL_WORDS,
  isRedactedEnvValue,
} from "./ConfigModal.tsx";
import type { ProjectConfig } from "../gen";

// Issue #1350: the configuration-save gate. While the app runs, the Configure
// modal must render Save disabled with the stop-first notice — and the gate
// must track `appRunning` exactly (the server owns the 409; the client mirrors
// it so the write is never offered while the app runs).

const baseConfig: ProjectConfig = {
  name: "demo",
  description: "A demo project",
  deployTarget: "http://localhost:8080",
  main: "main.ts",
  platforms: [],
  lang: "ts",
  app: "",
  env: { FOO: "bar" },
  createdMs: 0,
  updatedMs: 0,
};

const noop = () => {};
const neverCalled = () =>
  Promise.reject(new Error("onSave must not be called in a render test"));

const renderModal = (appRunning: boolean) =>
  renderToStaticMarkup(
    <ConfigModal
      config={baseConfig}
      appRunning={appRunning}
      onClose={noop}
      onSaved={noop}
      onSave={neverCalled}
    />,
  );

test("while the app runs, Save is disabled and the stop-first notice is shown", () => {
  const html = renderModal(true);
  const save = saveButton(html);
  assert.ok(
    / disabled[="]/.test(save),
    `Save must be disabled while the app runs: ${save}`,
  );
  assert.ok(
    /Stop the app before saving changes/.test(save),
    `Save must carry the stop-first tooltip: ${save}`,
  );
  assert.ok(
    html.includes("Stop the app before changing its configuration"),
    "the stop-first notice must be visible",
  );
});

test("while the app is stopped, Save is enabled and no notice is shown", () => {
  const html = renderModal(false);
  const save = saveButton(html);
  assert.ok(
    !/ disabled[="]/.test(save),
    `Save must be enabled while the app is stopped: ${save}`,
  );
  assert.ok(
    !html.includes("Stop the app before changing its configuration"),
    "no stop-first notice when the app is stopped",
  );
});

/** Extracts the Save button's opening tag (the primary action is the only
 * button whose text is exactly "Save"). */
function saveButton(html: string): string {
  const m = html.match(/<button[^>]*>Save<\/button>/);
  assert.ok(m, `no Save button found in:\n${html}`);
  return m[0];
}

// --- Defect-class guard -----------------------------------------------------
// The reviewed defect was a missing gate on the *configuration* write: the
// Configure modal's Save stayed live while the app ran, so the write reached
// the server and failed 409 `app_running`. The file editor's Save already
// carries the same gate (issue #889). Guard the class — "a configuration-write
// affordance left live while the app runs" — by asserting the modal's save
// button is disabled iff `appRunning`, so the gate cannot be removed or
// inverted without a red test. (A `busy` spinner-disable is not the gate.)

test("the configuration save affordance is gated on appRunning, not on busy", () => {
  // Render both states and diff the Save button's disabled attribute: it must
  // track `appRunning` exactly.
  const running = saveButton(renderModal(true));
  const stopped = saveButton(renderModal(false));
  assert.ok(/ disabled[="]/.test(running), "gated while running");
  assert.ok(!/ disabled[="]/.test(stopped), "live while stopped");

  // And the gate is `appRunning`, not the local `busy` spinner: the source
  // must disable on `appRunning` and short-circuit `save()` on it.
  const src = readFileSync(
    join(dirname(fileURLToPath(import.meta.url)), "ConfigModal.tsx"),
    "utf8",
  );
  assert.ok(
    /disabled=\{[^}]*appRunning/.test(src),
    "Save button must disable on appRunning",
  );
  assert.ok(
    /if \(appRunning\) return/.test(src),
    "save() must short-circuit on appRunning",
  );
});

// Issue #3085: secret env values are write-only. The server echoes them as
// `***`; the editor shows "set (hidden)" with Replace, never the placeholder
// as an editable value.
test("a redacted secret env value renders as set (hidden) with Replace", () => {
  const html = renderToStaticMarkup(
    <ConfigModal
      config={{ ...baseConfig, env: { API_TOKEN: "***", FOO: "bar" } }}
      appRunning={false}
      onClose={noop}
      onSaved={noop}
      onSave={neverCalled}
    />,
  );
  assert.ok(html.includes("set (hidden)"), html);
  assert.ok(html.includes(">Replace<"), html);
  assert.ok(!html.includes('value="***"'), "placeholder must not be editable");
  assert.ok(html.includes('value="bar"'), "non-secret values stay editable");
  // A hidden secret's key cannot be renamed (that would drop the secret).
  const keyInput = (k: string) =>
    html.match(new RegExp(`<input[^>]*value="${k}"[^>]*>`))?.[0] ?? "";
  assert.ok(keyInput("API_TOKEN").includes("readonly"), html);
  assert.ok(!keyInput("FOO").includes("readonly"), "plain keys stay editable");
});

// Issue #3085: a partially redacted value (URL userinfo, credential query
// param) is locked too — editing its text or renaming its key would stop the
// server matching it and save the literal placeholder over the credentials.
test("a partially redacted env value is locked until Replace", () => {
  const html = renderToStaticMarkup(
    <ConfigModal
      config={{ ...baseConfig, env: { GW: "https://***@gw.test/x" } }}
      appRunning={false}
      onClose={noop}
      onSaved={noop}
      onSave={neverCalled}
    />,
  );
  assert.ok(html.includes("(partly hidden)"), html);
  assert.ok(html.includes(">Replace<"), html);
  assert.ok(
    !html.includes('value="https://***@gw.test/x"'),
    "partially redacted value must not be an editable input",
  );
  const keyInput = html.match(/<input[^>]*value="GW"[^>]*>/)?.[0] ?? "";
  assert.ok(keyInput.includes("readonly"), html);
});

// Issue #3128: a literal value containing `***` is not a redacted echo; it
// stays an ordinary editable value.
test("a literal env value containing *** stays editable", () => {
  const html = renderToStaticMarkup(
    <ConfigModal
      config={{
        ...baseConfig,
        env: { BANNER: "left***right", DOC: "https://gw.test/a***b" },
      }}
      appRunning={false}
      onClose={noop}
      onSaved={noop}
      onSave={neverCalled}
    />,
  );
  assert.ok(!html.includes("hidden)"), html);
  assert.ok(html.includes('value="left***right"'), html);
  assert.ok(html.includes('value="https://gw.test/a***b"'), html);
});

test("isRedactedEnvValue matches placeholders, not substrings", () => {
  for (const v of [
    "***",
    "https://***@gw.test/x",
    "https://gw.test/?token=***",
    "https://gw.test/?%74oken=***#f",
    "https://h/?%74oken%FF=***",
    "https://h/?%74oken%zz=***",
    "a://h, https://gw.test/?api_key=***",
    // Rust `trim_start` treats U+0085 as whitespace (JS `trimStart` does not).
    "https://a/,\u0085https://***@b/",
  ])
    assert.ok(isRedactedEnvValue(v), v);
  for (const v of [
    "left***right",
    "a***",
    "https://gw.test/a***b",
    "x=***y",
    "http://h/?mode=***",
    "foo?token=***",
    "https://***x@gw.test",
    "https://gw.test/?paſſ=***",
    // ...and does not treat U+FEFF as whitespace (JS `trimStart` does).
    "https://a/,\uFEFFhttps://***@b/",
  ])
    assert.ok(!isRedactedEnvValue(v), v);
});

// No drift surface: the client's credential words are the server's.
test("CREDENTIAL_WORDS matches the server's secret_env list", () => {
  const rs = readFileSync(
    join(
      dirname(fileURLToPath(import.meta.url)),
      "../../../server/crates/nano-server-runtime/src/secret_env.rs",
    ),
    "utf8",
  );
  const block = rs.match(/const CREDENTIAL_WORDS[^=]*=\s*\[([^\]]*)\]/)?.[1];
  assert.ok(block, "CREDENTIAL_WORDS not found in secret_env.rs");
  const words = [...block.matchAll(/"([^"]*)"/g)].map((m) => m[1]);
  assert.deepEqual([...CREDENTIAL_WORDS], words);
});
