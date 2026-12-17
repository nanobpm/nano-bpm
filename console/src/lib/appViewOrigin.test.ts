import { test } from "node:test";
import assert from "node:assert/strict";
import { appFrameOrigin, appFrameSrc } from "./appViewOrigin.ts";

test("without an app origin the frame stays on the console origin", () => {
  assert.equal(appFrameOrigin(null, "https://c.example"), "https://c.example");
  assert.equal(
    appFrameOrigin(undefined, "https://c.example"),
    "https://c.example",
  );
  assert.equal(
    appFrameSrc("acme", "/console/app-view/acme/x?q=1", null),
    "/console/app-view/acme/x?q=1",
  );
});

test("with an app origin the frame starts at the handoff", () => {
  assert.equal(
    appFrameOrigin("https://apps.example", "https://c.example"),
    "https://apps.example",
  );
  assert.equal(
    appFrameSrc("acme", "/console/app-view/acme/x?q=1", "https://apps.example"),
    "/console/auth/app-handoff/acme?next=%2Fconsole%2Fapp-view%2Facme%2Fx%3Fq%3D1",
  );
});
