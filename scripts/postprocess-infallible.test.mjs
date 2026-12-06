// Guards allow_infallible_query_parse in scripts/postprocess-generated.py:
// its fail-closed check must use the same line-anchored predicate as the
// insertion loop, so an indented impl cannot silently become a no-op.
// Run: node --test scripts/postprocess-infallible.test.mjs

import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const py = `
import importlib.util, sys
spec = importlib.util.spec_from_file_location("pp", sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
out, n = m.allow_infallible_query_parse(sys.stdin.read())
print(n)
`;

function run(input) {
  return spawnSync("python3", ["-c", py, resolve(here, "postprocess-generated.py")], {
    input,
    encoding: "utf8",
  });
}

test("annotates column-0 FromStr impls", () => {
  const r = run("impl std::str::FromStr for A {\n}\nimpl std::str::FromStr for B {\n}\n");
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout.trim(), "2");
});

test("fails closed when only indented FromStr impls exist", () => {
  const r = run("    impl std::str::FromStr for A {\n    }\n");
  assert.notEqual(r.status, 0);
  assert.match(r.stderr + r.stdout, /line-anchored/);
});

test("fails closed when no FromStr impl exists", () => {
  assert.notEqual(run("struct X;\n").status, 0);
});
