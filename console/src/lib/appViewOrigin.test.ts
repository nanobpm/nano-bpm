import { test } from "node:test";
import assert from "node:assert/strict";
import {
  appEmbedPlaceholder,
  appEmbedState,
  appFrameOrigin,
  appFrameReferrerPolicy,
  appFrameSrc,
} from "./appViewOrigin.ts";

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

test("a running app with its origin still loading is not shown as stopped", () => {
  assert.equal(appEmbedState(true, undefined), "loading");
  assert.equal(appEmbedState(true, null), "embed");
  assert.equal(appEmbedState(true, "https://apps.example"), "embed");
  assert.equal(appEmbedState(false, undefined), "stopped");
  assert.equal(appEmbedState(false, null), "stopped");
  assert.doesNotMatch(appEmbedPlaceholder("loading").title, /Start the app/);
  assert.doesNotMatch(appEmbedPlaceholder("loading").card, /Start the app/);
  assert.match(appEmbedPlaceholder("stopped").card, /Start the app/);
});

test("only the handoff frame sends a same-origin referrer", () => {
  assert.equal(appFrameReferrerPolicy(null), "no-referrer");
  assert.equal(appFrameReferrerPolicy(undefined), "no-referrer");
  assert.equal(appFrameReferrerPolicy(""), "no-referrer");
  assert.equal(
    appFrameReferrerPolicy("https://apps.example.com"),
    "same-origin",
  );
});
