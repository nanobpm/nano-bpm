import { test } from "node:test";
import assert from "node:assert/strict";
import { renderToStaticMarkup } from "react-dom/server";
import { ApiBindingSection } from "./ApiBindingSection.tsx";

// #4907 / ADR 0059: the App inspector shows the spec the Urban runtime will
// serve, so `api: { enabled: true }` must resolve to the conventional path.

const render = (manifest: unknown) =>
  renderToStaticMarkup(<ApiBindingSection manifest={manifest} />);

test("api.enabled without spec resolves the conventional openapi.yaml", () => {
  const html = render({ api: { enabled: true } });
  assert.match(html, /<code[^>]*>openapi\.yaml<\/code>/);
  assert.match(html, /<code[^>]*>operations<\/code>/);
});

test("an explicit spec and dir win over the conventions", () => {
  const html = render({
    api: { enabled: true, spec: "api/spec.json", dir: "handlers" },
  });
  assert.match(html, /<code[^>]*>api\/spec\.json<\/code>/);
  assert.match(html, /<code[^>]*>handlers<\/code>/);
  assert.doesNotMatch(html, /openapi\.yaml/);
});

test("no section when the app has no API surface", () => {
  for (const manifest of [
    undefined,
    {},
    { api: {} },
    { api: { enabled: false, spec: "openapi.yaml" } },
  ]) {
    assert.equal(render(manifest), "", JSON.stringify(manifest));
  }
});
