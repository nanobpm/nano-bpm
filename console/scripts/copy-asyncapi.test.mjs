// Guard for CodeQL js/incomplete-html-attribute-sanitization (nanobpm/nano-bpm#2679):
// copy-asyncapi.mjs must use the shared docs-render escapers (one canonical
// implementation) and escape quote characters in attribute positions.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { escAttr } from "./docs-render.mjs";

const src = readFileSync(
  new URL("./copy-asyncapi.mjs", import.meta.url),
  "utf8",
);

test("copy-asyncapi has no ad-hoc escaper of its own", () => {
  assert.doesNotMatch(src, /const esc\s*=/);
  assert.match(src, /from "\.\/docs-render\.mjs"/);
});

test("attribute interpolations go through escAttr", () => {
  assert.doesNotMatch(src, /="[^"]*\$\{esc\(/);
});

test('escAttr neutralises a "-breakout', () => {
  assert.equal(
    escAttr('x" onmouseover="a<b>&'),
    "x&quot; onmouseover=&quot;a&lt;b&gt;&amp;",
  );
});
