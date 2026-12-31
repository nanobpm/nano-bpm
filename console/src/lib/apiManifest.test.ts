import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import { readAppManifest } from "./api.ts";

const realFetch = globalThis.fetch;
afterEach(() => {
  globalThis.fetch = realFetch;
});
const respond = (body: string, init?: ResponseInit) => {
  globalThis.fetch = async () => new Response(body, init);
};

test("returns the manifest's text", async () => {
  respond("{}", { headers: { "X-File-Binary": "false" } });
  assert.equal(await readAppManifest("app"), "{}");
});

test("returns null only when the project has no manifest", async () => {
  respond("no such file", { status: 404 });
  assert.equal(await readAppManifest("app"), null);
  respond("boom", { status: 500 });
  await assert.rejects(readAppManifest("app"), /boom/);
});

test("rejects a manifest the server reports as binary", async () => {
  // The server says "binary" for a NUL byte or invalid UTF-8: the manifest
  // exists but is unreadable, which is not the same as having none.
  respond(JSON.stringify({ absPath: "/tmp/app/nano.app.json", size: 3 }), {
    headers: { "X-File-Binary": "true" },
  });
  await assert.rejects(readAppManifest("app"), /nano\.app\.json is not a text/);
});
