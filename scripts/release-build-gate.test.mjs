// #3742: a timed-out/cancelled `build` leg must fail the release loudly,
// not silently skip `publish`; and the cap must keep headroom over the
// slowest (darwin) leg.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const wf = readFileSync(new URL("../.github/workflows/publish-c8ctl-binaries.yml", import.meta.url), "utf8");

function jobBlock(name) {
  const m = wf.match(new RegExp(`\\n  ${name}:\\n([\\s\\S]*?)(?=\\n  [A-Za-z0-9_-]+:\\n|$)`));
  assert.ok(m, `job ${name} missing`);
  return m[1];
}

test("build cap leaves headroom over the 90-min darwin legs", () => {
  const cap = Number(jobBlock("build").match(/\n    timeout-minutes: (\d+)/)[1]);
  assert.ok(cap >= 150, `build timeout-minutes ${cap} < 150`);
});

test("build-gate runs on tags even when build is cancelled, and fails unless success", () => {
  const g = jobBlock("build-gate");
  assert.match(g, /if: \$\{\{ always\(\) && github\.ref_type == 'tag' \}\}/);
  assert.match(g, /needs: build\n/);
  assert.match(g, /BUILD_RESULT: \$\{\{ needs\.build\.result \}\}/);
  assert.match(g, /"\$BUILD_RESULT" != "success"[\s\S]*exit 1/);
});
