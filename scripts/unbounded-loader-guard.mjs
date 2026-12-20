#!/usr/bin/env node
// Unbounded read-model loader guard (#3641).
//
// The read model's full-table loaders (`store.jobs()`, `store.incidents()`,
// `store.process_instances()`, ...) materialise every row of a table. On a
// request path that is O(table), which is exactly what epic #3641 removes.
// This guard scans NON-TEST server code for calls to them and fails when a
// file calls a loader more often than the ratchet baseline below allows.
// The baseline may only shrink: migrate a call site, then lower (or delete)
// its entry. A new call site fails CI with the file, line and loader.
//
// Test code is exempt: `*_tests.rs`, `tests.rs`, anything under a `tests/`
// or `*_tests/` directory, and `#[cfg(test)] mod … { … }` blocks.
//
// Usage: node scripts/unbounded-loader-guard.mjs [repo-root]

import { readFileSync, readdirSync, statSync } from "node:fs";
import { join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";

/** Every unbounded `Vec` full-table loader of the read model. */
export const LOADERS = [
  "element_instances",
  "jobs",
  "try_agent_instances",
  "agent_instances",
  "message_subscriptions",
  "decision_instances",
  "decision_definitions",
  "process_instances",
  "process_definitions",
  "incidents",
  "user_tasks",
  "variables",
];

/**
 * Ratchet baseline: `path -> { loader: max calls }` for non-test call sites
 * still pending migration. It may only shrink.
 * Tracked in the #3641 follow-up issue linked from the PR.
 */
export const BASELINE = {
  "server/src/instance_collection.rs": { process_instances: 3, incidents: 2, element_instances: 1 },
  "server/src/console_api.rs": { process_definitions: 2 },
  "server/src/main.rs": { process_definitions: 1, jobs: 2, process_instances: 1 },
  "server/src/mcp/processes_tools.rs": { process_definitions: 1 },
  "server/src/search/agent_wait.rs": { message_subscriptions: 1 },
  "server/src/search/decisions.rs": { decision_instances: 1, decision_definitions: 1 },
  "server/src/search/message_subscriptions.rs": { process_definitions: 2 },
  "server/src/search/process.rs": { process_definitions: 1 },
};

/** True when `rel` (posix path) is test-only code. */
export function isTestPath(rel) {
  const parts = rel.split("/");
  const file = parts[parts.length - 1];
  if (file === "tests.rs" || file.endsWith("_tests.rs")) return true;
  return parts.slice(0, -1).some((d) => d === "tests" || d.endsWith("_tests"));
}

/** Blank out `#[cfg(test)]`-gated items (module or fn bodies), keeping line numbers. */
export function stripCfgTest(src) {
  const lines = src.split("\n");
  for (let i = 0; i < lines.length; i++) {
    if (!/^\s*#\[cfg\(test\)\]\s*$/.test(lines[i])) continue;
    // Find the item's opening brace, then its matching close.
    let depth = 0;
    let opened = false;
    let j = i;
    for (; j < lines.length; j++) {
      const code = lines[j].replace(/\/\/.*$/, "");
      if (!opened && /;\s*$/.test(code) && !code.includes("{")) break; // `#[cfg(test)] use …;`
      for (const ch of code) {
        if (ch === "{") {
          depth++;
          opened = true;
        } else if (ch === "}") depth--;
      }
      if (opened && depth <= 0) break;
    }
    for (let k = i; k <= j && k < lines.length; k++) lines[k] = "";
    i = j;
  }
  return lines.join("\n");
}

/**
 * Receivers that are NOT the read model: the engine journal's
 * `journal.incidents()` reads engine state, not a read-model table.
 */
export const NON_READ_MODEL_RECEIVERS = ["journal"];

/** `[{ loader, line }]` calls of an unbounded read-model loader in `src`. */
export function findLoaderCalls(src) {
  const code = stripCfgTest(src)
    .split("\n")
    .map((l) => l.replace(/\/\/.*$/, ""))
    .join("\n");
  const re = new RegExp(`([A-Za-z_][A-Za-z0-9_]*)?\\s*\\.(${LOADERS.join("|")})\\(\\)`, "g");
  const out = [];
  for (const m of code.matchAll(re)) {
    if (NON_READ_MODEL_RECEIVERS.includes(m[1])) continue;
    const line = code.slice(0, m.index + m[0].length).split("\n").length;
    out.push({ loader: m[2], line });
  }
  return out;
}

function walk(dir, acc) {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, acc);
    else if (name.endsWith(".rs")) acc.push(p);
  }
  return acc;
}

/** Violations: calls above the baseline, plus stale (too generous) baseline entries. */
export function check(root, baseline = BASELINE) {
  const errors = [];
  const seen = {};
  for (const abs of walk(join(root, "server", "src"), [])) {
    const rel = relative(root, abs).split(sep).join("/");
    if (isTestPath(rel)) continue;
    const calls = findLoaderCalls(readFileSync(abs, "utf8"));
    const byLoader = {};
    for (const c of calls) (byLoader[c.loader] ??= []).push(c.line);
    for (const [loader, lns] of Object.entries(byLoader)) {
      const allowed = baseline[rel]?.[loader] ?? 0;
      (seen[rel] ??= {})[loader] = lns.length;
      if (lns.length > allowed) {
        errors.push(
          `${rel}: ${lns.length} call(s) of unbounded loader .${loader}() (lines ${lns.join(", ")}), baseline allows ${allowed}. Use a keyed, bounded or query-layer read instead (#3641).`,
        );
      }
    }
  }
  for (const [rel, per] of Object.entries(baseline)) {
    for (const [loader, allowed] of Object.entries(per)) {
      const actual = seen[rel]?.[loader] ?? 0;
      if (actual < allowed) {
        errors.push(
          `${rel}: baseline allows ${allowed} .${loader}() call(s) but only ${actual} remain; lower the BASELINE entry in scripts/unbounded-loader-guard.mjs (the ratchet only shrinks).`,
        );
      }
    }
  }
  return errors;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const root = process.argv[2] ?? join(fileURLToPath(new URL(".", import.meta.url)), "..");
  const errors = check(root);
  if (errors.length) {
    for (const e of errors) console.error(`::error::${e}`);
    process.exit(1);
  }
  console.log("unbounded-loader-guard: no new unbounded loader call sites in server code");
}
