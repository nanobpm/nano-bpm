// #2854 review: the gateway checks a signed-in browser's `Origin` against
// `Host` on every cookie-authenticated write, so every dev-server proxy must
// forward the browser-facing `Host`. A proxy with `changeOrigin: true`
// rewrites it to the backend's and signed-in writes through Vite fail.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

test("every Vite dev proxy keeps the browser-facing Host", () => {
  const src = readFileSync(
    new URL("../../vite.config.ts", import.meta.url),
    "utf8",
  );
  const entries = [...src.matchAll(/"(\/[^"]*)":\s*\{([^}]*)\}/g)];
  assert.ok(entries.length >= 3, "found the proxy entries");
  for (const [, path, body] of entries) {
    assert.match(
      body,
      /changeOrigin:\s*false/,
      `${path} must keep the browser Host`,
    );
  }
});
