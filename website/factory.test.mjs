import { readFileSync } from "node:fs";
import assert from "node:assert/strict";
import test from "node:test";
import { buildSite } from "./test-build.mjs";

const site = buildSite();
const home = site("index.html");

test("factory entrance links to working product pages and the real demo", () => {
  assert.ok(home.includes("Give your agents projects, <em>not just prompts.</em>"));
  assert.ok(home.includes("astro-island") && home.includes("What would you like to do?"));
  assert.ok(!home.includes("/demo/?delivery=1"));
  const lab = home.split('<div id="delivery">')[1].split('</astro-island>')[0];
  assert.doesNotMatch(lab, /Live BPMN|View this run|Dispatch graph|class="plan"/);
  assert.match(lab, /Build your own agent workflows[\s\S]*Try it: Publish a video[\s\S]*Nano Agent Graph Engine[\s\S]*Automate software delivery[\s\S]*Try it: Deliver a software project[\s\S]*Nano Workforce/);
  assert.ok(
    site("built-with-nano/index.html").includes("/built-with-nano/pipeline/"),
  );
  assert.doesNotMatch(home, /pipeline monitor|stale board|minutes observed/i);
  for (const path of [
    "nano-coder",
    "workforce",
    "agent-graph-engine",
    "studio",
    "engine",
    "built-with-nano",
  ]) {
    assert.ok(home.includes(`href="/${path}/"`), path);
    const html = site(`${path}/index.html`);
    assert.equal(html.match(/<h1[ >]/g)?.length, 1, path);
    assert.ok(html.includes('href="/#products"'));
  }
});

test("delivery history is dated, inspectable without JS and links to the primary evidence", () => {
  const report = site("built-with-nano/pipeline/index.html");
  for (const path of ["issues/1717", "pull/1721", "releases/tag/v0.313.0"]) {
    assert.ok(
      report.includes(`https://github.com/nanobpm/nano-workforce/${path}`),
    );
  }
  assert.ok(report.includes("20 Dec 2026"));
  assert.deepEqual(
    [...report.matchAll(/<meter [^>]*value="(\d+)"/g)].map((m) => +m[1]),
    [7, 4, 5, 6, 11, 15],
  );
  assert.ok(report.includes("37%"));
  assert.ok(report.includes("100%"));
});

test("the delivery island and standalone demo use matching runtime versions", () => {
  const lock = (path) =>
    JSON.parse(readFileSync(new URL(path, import.meta.url), "utf8")).packages;
  const siteLock = lock("./package-lock.json");
  const demoLock = lock("./demo/package-lock.json");
  for (const name of [
    "react",
    "react-dom",
    "@nanobpm/bojtos-kit",
    "@nanobpm/bojtos-react",
    "bpmn-js",
    "@nanobpm/engine-wasm",
  ]) {
    const key = "node_modules/" + name;
    assert.equal(siteLock[key].version, demoLock[key].version, name);
  }
});

test("architecture layer headings link to their product guides, not the homepage", () => {
  const html = site("architecture/index.html");
  assert.match(html, /href="\/agent-graph-engine\/"/);
});
