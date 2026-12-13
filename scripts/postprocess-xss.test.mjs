// Guards remove_xss_input_guard in scripts/postprocess-generated.py (#2918):
// the generated input XSS guard must be neutralised for every validator, and
// the pass must fail closed when an HTML sniff survives or the generator
// changes the guard's shape.
// Run: node --test scripts/postprocess-xss.test.mjs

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
out, n = m.remove_xss_input_guard(sys.stdin.read())
sys.stdout.write(out)
`;

const run = (input) =>
  spawnSync("python3", ["-c", py, resolve(here, "postprocess-generated.py")], {
    input,
    encoding: "utf8",
  });

const SIG =
  "pub fn check_xss_string(v: &str) -> std::result::Result<(), validator::ValidationError> {\n";
const BODY =
  "    if ammonia::is_html(v) {\n" +
  '        std::result::Result::Err(validator::ValidationError::new("xss detected"))\n' +
  "    } else {\n" +
  "        std::result::Result::Ok(())\n" +
  "    }\n";
// The generator's shape: the string guard plus a list validator that sniffs directly.
const GENERATED =
  SIG + BODY + "}\n" +
  "pub fn check_xss_vec_string(v: &[String]) -> R {\n" +
  "    if v.iter().any(|i| ammonia::is_html(i)) { E } else { O }\n}\n";

test("neutralises the guard and reroutes every validator through it", () => {
  const r = run(GENERATED);
  assert.equal(r.status, 0, r.stderr);
  assert.ok(!r.stdout.includes("ammonia::is_html("), r.stdout);
  assert.ok(r.stdout.includes("check_xss_string(i).is_err()"), r.stdout);
  assert.ok(r.stdout.includes("    std::result::Result::Ok(())\n}"), r.stdout);
  // Idempotent: a second pass is a no-op.
  const again = run(r.stdout);
  assert.equal(again.status, 0, again.stderr);
  assert.equal(again.stdout, r.stdout);
});

test("fails closed when the guard body has an unexpected shape", () => {
  const r = run(SIG + "    if sniff(v) { E } else { O }\n}\n");
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /unexpected body/);
});

test("fails closed when an HTML sniff survives outside the guard", () => {
  const r = run("fn other(v: &str) -> bool { ammonia::is_html(&v[..]) }\n");
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /ammonia::is_html/);
});
