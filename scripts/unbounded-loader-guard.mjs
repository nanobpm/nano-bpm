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
  "variable_rows",
  "incident_rows",
  "audit_logs",
  "active_instance_candidates",
  "suspended_process_instance_keys",
  "message_start_subscriptions",
  "event_waits",
  "correlated_message_subscriptions",
  "message_correlation_definitions",
  "decision_requirements",
  "resources_meta",
  "try_process_instances_any",
  "try_decision_instances",
  "try_decision_instances_with_archive",
  "archived_correlated_message_subscriptions",
];

/** Argument-less `Vec` APIs that return handles, not table rows (drift-check exemptions). */
export const NOT_TABLE_LOADERS = ["connections"];

/**
 * Ratchet baseline: `path -> { loader: max calls }` for non-test call sites
 * still pending migration. It may only shrink.
 * Tracked in the #3641 follow-up issue linked from the PR.
 */
export const BASELINE = {
  "server/src/instance_collection.rs": { try_process_instances_any: 1, process_instances: 3, incidents: 2, element_instances: 1 },
  "server/src/console_api.rs": { process_definitions: 2 },
  "server/src/main.rs": { try_process_instances_any: 1, try_decision_instances_with_archive: 1, process_definitions: 1, jobs: 2, process_instances: 1, active_instance_candidates: 2 },
  "server/src/mcp/processes_tools.rs": { process_definitions: 1, message_start_subscriptions: 1 },
  "server/src/search/agent_wait.rs": { message_subscriptions: 1 },
  "server/src/search/decisions.rs": { decision_instances: 1, decision_definitions: 1, decision_requirements: 1 },
  "server/src/search/message_subscriptions.rs": { process_definitions: 2, message_start_subscriptions: 1 },
  "server/src/search/process.rs": { process_definitions: 1 },
  "server/src/search/remaining.rs": { audit_logs: 1, resources_meta: 1 },
};

/** True when `rel` (posix path) is test-only code. */
export function isTestPath(rel) {
  const parts = rel.split("/");
  const file = parts[parts.length - 1];
  if (file === "tests.rs" || file.endsWith("_tests.rs")) return true;
  return parts.slice(0, -1).some((d) => d === "tests" || d.endsWith("_tests"));
}

/**
 * Mask comments and string/char literals with spaces (newlines kept), so the
 * scanners below see only Rust code tokens: a `"{"` or `// .jobs()` inside a
 * literal or comment can neither unbalance a brace count nor count as a call.
 */
export function maskLiterals(src) {
  const out = src.split("");
  const blank = (a, b) => {
    for (let k = a; k < b && k < out.length; k++) if (out[k] !== "\n") out[k] = " ";
  };
  let i = 0;
  const n = src.length;
  while (i < n) {
    const c = src[i];
    const next = src[i + 1];
    if (c === "/" && next === "/") {
      let j = i;
      while (j < n && src[j] !== "\n") j++;
      blank(i, j);
      i = j;
    } else if (c === "/" && next === "*") {
      let depth = 1;
      let j = i + 2;
      while (j < n && depth > 0) {
        if (src[j] === "/" && src[j + 1] === "*") (depth++, (j += 2));
        else if (src[j] === "*" && src[j + 1] === "/") (depth--, (j += 2));
        else j++;
      }
      blank(i, j);
      i = j;
    } else if (/[rb]/.test(c) && !/[A-Za-z0-9_]/.test(src[i - 1] ?? "")) {
      // raw strings: r"..", r#".."#, br#".."#
      const m = /^b?r(#*)"/.exec(src.slice(i, i + 260));
      if (m) {
        const close = '"' + m[1];
        const k = src.indexOf(close, i + m[0].length);
        const j = k < 0 ? n : k + close.length;
        blank(i, j);
        i = j;
      } else if (c === "b" && (next === '"' || next === "'")) {
        i++; // byte literal: handled as a plain literal next iteration
      } else i++;
    } else if (c === '"') {
      let j = i + 1;
      while (j < n && src[j] !== '"') j += src[j] === "\\" ? 2 : 1;
      blank(i, j + 1);
      i = j + 1;
    } else if (c === "'") {
      // char literal ('x', '\n', '\u{..}') vs lifetime ('a)
      const m = /^'(?:\\(?:u\{[0-9A-Fa-f]+\}|x[0-9A-Fa-f]{2}|.)|[^\\'])'/su.exec(src.slice(i, i + 16));
      if (m) {
        blank(i, i + m[0].length);
        i += m[0].length;
      } else i++;
    } else i++;
  }
  return out.join("");
}

/**
 * Whether the `<` at `j` opens a generic argument list rather than being a
 * comparison/shift operator: rustfmt-style generics attach with no space to
 * a path segment (`Vec<`, `::<`, `impl<`), never to a numeric literal, and
 * are not followed by `<`/`=` (`<<`, `<=`).
 */
export function isGenericOpen(code, j) {
  const nx = code[j + 1];
  if (nx === "<" || nx === "=" || code[j - 1] === "<") return false;
  const tok = /([A-Za-z0-9_]+|::)$/.exec(code.slice(Math.max(0, j - 80), j));
  if (!tok) return false;
  return tok[1] === "::" || !/^[0-9]/.test(tok[1]);
}

/**
 * Blank out exactly the construct each `#[cfg(test)]` attribute gates,
 * keeping line numbers. Token-aware over masked code: the item ends at its
 * matching `}` (a block item), or at the first `;`/`,` outside brackets (a
 * `use`, a struct field, a match arm), or before the enclosing `}`.
 */
export function stripCfgTest(src) {
  const code = maskLiterals(src);
  const out = src.split("");
  const re = /#\[\s*cfg\s*\(\s*test\s*\)\s*\]/g;
  let m;
  while ((m = re.exec(code))) {
    let j = m.index + m[0].length;
    let depth = 0; // ( and [
    let angle = 0; // generic < .. > only (comparison/shift operators are not delimiters)
    let end = code.length;
    for (; j < code.length; j++) {
      const ch = code[j];
      const prev = code[j - 1];
      if (ch === "(" || ch === "[") depth++;
      else if (ch === ")" || ch === "]") depth = Math.max(0, depth - 1);
      else if (ch === "<") {
        if (isGenericOpen(code, j)) angle++;
        else if (code[j + 1] === "<" || code[j + 1] === "=") j++; // `<<`, `<=`
      } else if (ch === ">") {
        if (prev === "-" || prev === "=") continue; // `->`, `=>`
        if (angle > 0) angle--;
        else if (code[j + 1] === ">" || code[j + 1] === "=") j++; // `>>`, `>=`
      } else if (depth > 0 || angle > 0) continue;
      else if ((ch === ";" || ch === ",")) {
        end = j + 1;
        break;
      } else if (ch === "}") {
        end = j; // enclosing scope closes: the gated construct ended
        break;
      } else if (ch === "{") {
        let b = 0;
        let k = j;
        for (; k < code.length; k++) {
          if (code[k] === "{") b++;
          else if (code[k] === "}" && --b === 0) break;
        }
        end = Math.min(k + 1, code.length);
        // `#[cfg(test)] x: T = S { .. },` / `;` — take a trailing terminator too
        break;
      }
    }
    for (let k = m.index; k < end; k++) if (out[k] !== "\n") out[k] = " ";
    re.lastIndex = end;
  }
  return out.join("");
}

/**
 * Receivers that are NOT the read model: the engine journal's
 * `journal.incidents()` reads engine state, not a read-model table.
 */
export const NON_READ_MODEL_RECEIVERS = ["journal"];

/** `[{ loader, line }]` calls of an unbounded read-model loader in `src`. */
export function findLoaderCalls(src) {
  const code = maskLiterals(stripCfgTest(src));
  const re = new RegExp(`\\.\\s*(${LOADERS.join("|")})\\s*\\(\\s*\\)`, "g");
  const out = [];
  let line = 1;
  let pos = 0;
  for (const m of code.matchAll(re)) {
    const receiver = /([A-Za-z_][A-Za-z0-9_]*)\s*$/.exec(code.slice(Math.max(0, m.index - 200), m.index));
    if (receiver && NON_READ_MODEL_RECEIVERS.includes(receiver[1])) continue;
    const end = m.index + m[0].indexOf(m[1]);
    for (; pos < end; pos++) if (code.charCodeAt(pos) === 10) line++;
    out.push({ loader: m[1], line });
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
