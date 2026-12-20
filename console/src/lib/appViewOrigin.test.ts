import { test } from "node:test";
import assert from "node:assert/strict";
import {
  appEmbedPlaceholder,
  appEmbedState,
  appFrameOrigin,
  appFrameReferrerPolicy,
  appFrameSrc,
  appDeepLink,
  appLandingSrc,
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

test("a signed-out deep link's confined `next` wins over the manifest path (#3747)", () => {
  const o = "https://c.example";
  const manifest = "/console/app-view/acme/";
  const q = (n: string) => `?next=${encodeURIComponent(n)}`;
  assert.equal(
    appLandingSrc(
      "acme",
      manifest,
      q("/console/app-view/acme/orders/7?t=1#/r"),
      o,
    ),
    "/console/app-view/acme/orders/7?t=1#/r",
  );
  assert.equal(appLandingSrc("acme", manifest, "", o), manifest);
  for (const bad of [
    "/console/app-view/other/x",
    "/console/app-view/acme/../../api",
    "/console/app-view/acme/%2e%2e/x",
    "//evil.example/console/app-view/acme/",
    "https://evil.example/console/app-view/acme/",
    "/console/app-view/acme\\..\\x",
    "/console/auth/logout",
  ]) {
    assert.equal(appLandingSrc("acme", manifest, q(bad), o), manifest, bad);
  }
});

test("an explicit `next` equal to the manifest path is a destination, not absent (#3747)", () => {
  const o = "https://c.example";
  const q = (n: string) => `?next=${encodeURIComponent(n)}`;
  assert.equal(
    appDeepLink("acme", q("/console/app-view/acme/dashboard"), o),
    "/console/app-view/acme/dashboard",
  );
  assert.equal(appDeepLink("acme", "", o), null);
  assert.equal(appDeepLink("acme", q("/console/app-view/other/x"), o), null);
});
