import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { test } from "node:test";

import { check, findLoaderCalls, isTestPath, stripCfgTest } from "./unbounded-loader-guard.mjs";

function repo(files) {
  const root = mkdtempSync(join(tmpdir(), "loader-guard-"));
  for (const [rel, src] of Object.entries(files)) {
    mkdirSync(dirname(join(root, rel)), { recursive: true });
    writeFileSync(join(root, rel), src);
  }
  return root;
}

test("finds a loader call split across lines and reports its line", () => {
  const calls = findLoaderCalls("fn f() {\n    self.store\n        .jobs()\n        .len();\n}\n");
  assert.deepEqual(calls, [{ loader: "jobs", line: 3 }]);
});

test("keyed and scoped reads are not loaders", () => {
  assert.deepEqual(findLoaderCalls("s.user_task(k); s.jobs_of_instance(k); s.incident(k);"), []);
});

test("engine journal reads are not read-model loaders", () => {
  assert.deepEqual(findLoaderCalls("journal\n  .incidents()\n"), []);
});

test("comments and cfg(test) items are exempt", () => {
  const src = [
    "// store.jobs() in a comment",
    "fn prod() {}",
    "#[cfg(test)]",
    "mod tests {",
    "    fn t() { let _ = s.jobs(); { s.incidents(); } }",
    "}",
    "#[cfg(test)]",
    "use foo::bar;",
    "fn later() { s.user_tasks(); }",
  ].join("\n");
  assert.equal(stripCfgTest(src).split("\n").length, 9);
  assert.deepEqual(findLoaderCalls(src), [{ loader: "user_tasks", line: 9 }]);
});

test("test paths are exempt", () => {
  assert.ok(isTestPath("server/src/foo_tests.rs"));
  assert.ok(isTestPath("server/src/search/tests/jobs.rs"));
  assert.ok(isTestPath("server/src/clustered_startup_tests/mod.rs"));
  assert.ok(isTestPath("server/src/search/process/tests.rs"));
  assert.ok(!isTestPath("server/src/main.rs"));
});

test("a new call site above the baseline fails, naming file, line and loader", () => {
  const root = repo({ "server/src/main.rs": "fn h() {\n  store.incidents();\n}\n" });
  const errs = check(root, {});
  assert.equal(errs.length, 1);
  assert.match(errs[0], /server\/src\/main\.rs: 1 call\(s\) of unbounded loader \.incidents\(\) \(lines 2\)/);
});

test("baseline admits pending call sites and must shrink when they migrate", () => {
  const root = repo({ "server/src/a.rs": "fn h() { store.jobs(); }\n" });
  assert.deepEqual(check(root, { "server/src/a.rs": { jobs: 1 } }), []);
  const stale = check(root, { "server/src/a.rs": { jobs: 2 } });
  assert.equal(stale.length, 1);
  assert.match(stale[0], /only 1 remain/);
});

test("the real repository passes the guard", () => {
  const root = join(dirname(fileURLToPath(import.meta.url)), "..");
  assert.deepEqual(check(root), []);
});
