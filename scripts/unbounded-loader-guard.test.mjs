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

test("a cfg(test) struct field strips only that field, not the following ones", () => {
  const src = [
    "struct S {",
    "    #[cfg(test)]",
    "    probe: u8,",
    "    real: u8,",
    "}",
    "fn prod() { store.jobs(); }",
  ].join("\n");
  assert.deepEqual(findLoaderCalls(src), [{ loader: "jobs", line: 6 }]);
});

test("braces inside literals and comments do not unbalance a cfg(test) item", () => {
  const src = [
    "#[cfg(test)]",
    'fn helper() -> &\'static str { let _c = \'{\'; /* { */ "{" }',
    "fn prod() { store.jobs(); }",
    'fn raw() -> &\'static str { r#"store.jobs() {"# }',
  ].join("\n");
  assert.deepEqual(findLoaderCalls(src), [{ loader: "jobs", line: 3 }]);
});

test("every full-table read-model loader is guarded, including the long tail", () => {
  for (const l of ["audit_logs", "resources_meta", "decision_requirements", "message_start_subscriptions"]) {
    assert.deepEqual(findLoaderCalls(`fn h() { store.${l}(); }`), [{ loader: l, line: 1 }]);
  }
});

test("LOADERS covers every argument-less Vec-returning ReadModel API (no drift)", async () => {
  const { LOADERS, NOT_TABLE_LOADERS } = await import("./unbounded-loader-guard.mjs");
  const { readdirSync, readFileSync, statSync } = await import("node:fs");
  const root = join(dirname(fileURLToPath(import.meta.url)), "..", "read-model", "src");
  const files = [];
  const walk = (d) => {
    for (const n of readdirSync(d)) {
      const p = join(d, n);
      if (statSync(p).isDirectory()) walk(p);
      else if (n.endsWith(".rs") && !isTestPath(p)) files.push(p);
    }
  };
  walk(root);
  const missing = new Set();
  for (const f of files) {
    const src = stripCfgTest(readFileSync(f, "utf8"));
    for (const m of src.matchAll(/pub fn ([a-z_][a-z0-9_]*)\s*\(\s*&self\s*,?\s*\)\s*->\s*(?:[A-Za-z_:]*Result\s*<\s*)?Vec\s*</g)) {
      if (!LOADERS.includes(m[1]) && !NOT_TABLE_LOADERS.includes(m[1])) missing.add(m[1]);
    }
  }
  assert.deepEqual([...missing], []);
});

test("a cfg(test) fn with a generic return type is masked whole", () => {
  const src = [
    "#[cfg(test)]",
    "fn helper() -> Result<(), Error> { store.jobs(); Ok(()) }",
    "fn h(m: HashMap<u8, u8>) { store.incidents(); }",
  ].join("\n");
  assert.deepEqual(findLoaderCalls(src), [{ loader: "incidents", line: 3 }]);
});

test("comparison and shift operators in a cfg(test) item do not mask later production code", () => {
  for (const init of ["1 < 2", "1 << 3", "a <= b", "x > y", "1 >> 2", "(a < b) && c >= d", "f::<u8>(n < 3)"]) {
    const src = [`#[cfg(test)]`, `const FLAG: bool = ${init};`, "fn prod() { store.jobs(); }"].join("\n");
    assert.deepEqual(findLoaderCalls(src), [{ loader: "jobs", line: 3 }], init);
  }
  const gen = ["#[cfg(test)]", "fn h() -> Vec<Vec<u8>> { store.jobs(); vec![] }", "fn p() { store.jobs(); }"].join("\n");
  assert.deepEqual(findLoaderCalls(gen), [{ loader: "jobs", line: 3 }]);
});

test("comments and whitespace between call tokens do not hide a loader", () => {
  assert.deepEqual(findLoaderCalls("s.jobs(/* full history */);"), [{ loader: "jobs", line: 1 }]);
  assert.deepEqual(findLoaderCalls("s.jobs/* c */();"), [{ loader: "jobs", line: 1 }]);
  assert.deepEqual(findLoaderCalls("s.\n  jobs(\n  );"), [{ loader: "jobs", line: 2 }]);
});

test("qualified-Result and multiline loader signatures are inventoried", () => {
  for (const l of ["try_process_instances_any", "try_decision_instances_with_archive"]) {
    assert.deepEqual(findLoaderCalls(`fn h() { store.${l}(); }`), [{ loader: l, line: 1 }]);
  }
});
