#!/usr/bin/env node
// Release pre-flight: every GitHub Actions variable and secret the release
// workflows need must exist BEFORE a release tag is pushed (#2522).
//
// Failure mode this exists to kill: v0.16.0's `publish` job in
// publish-c8ctl-binaries.yml stopped 70 minutes after tagging because the
// `gateway-release` environment had no PLUGIN_RELEASE_APP_CLIENT_ID variable /
// PLUGIN_RELEASE_APP_PRIVATE_KEY secret — by then the tag, the npm publish and
// the ProcessOS release were already out. A release prerequisite was only
// checked by the late job that needed it.
//
// Single source of truth: the required names are DERIVED from the workflow
// files themselves (every `vars.X` / `secrets.X` reference, attributed to the
// `environment:` of the job it appears in). There is no hand-maintained list.
// A reference the derivation cannot resolve statically (`secrets[...]`,
// `toJSON(secrets)`, `secrets: inherit`, a dynamic `environment:`) is reported
// as unresolvable, and the CI guard (release-preflight.test.mjs) fails on it.
//
// A reference the workflow deliberately tolerates being unset (it skips the
// step) carries a trailing `# release-preflight: optional` comment and is not
// required.
//
// Names only: this never reads a value (the GitHub API never returns secret
// values; for variables only `.name` is used).
//
// Usage:
//   node scripts/release-preflight.mjs                       # every release workflow
//   node scripts/release-preflight.mjs --workflow publish-c8ctl-binaries.yml
// `make release-tags` runs it automatically for the trains it is about to tag.

import { readFileSync, readdirSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

/** Provided by the Actions runtime; never configured by a human. */
export const BUILTIN_SECRETS = new Set(["GITHUB_TOKEN"]);

/** Trailing comment marking a reference whose absence the workflow tolerates. */
export const OPTIONAL_MARKER = /#\s*release-preflight:\s*optional\b/;

/** Release workflows: the files the derivation covers. */
export const RELEASE_WORKFLOW_RE = /^(release|publish)-.*\.ya?ml$/;

/**
 * Strip a YAML comment: a `#` at line start or after whitespace, OUTSIDE a
 * quoted scalar. A `#` inside '…' or "…" is content (it must not hide a
 * reference that follows it on the same line).
 */
/**
 * In YAML a quote opens a quoted scalar only at the START of a value: the first
 * non-space character of the line, or right after `key: `, `- `, `[`, `{` or
 * `,`. Inside a plain scalar (`run: echo don't`) a quote is literal content.
 */
function valueStart(line, i) {
  let before = line.slice(0, i).replace(/\s+$/, "");
  // Node properties (an `&anchor` and/or a `!tag`) may precede the quote:
  // `KEY: &a !!str "…"` still opens a quoted scalar. Strip them first.
  if (i > 0 && /\s/.test(line[i - 1])) {
    let prev;
    do {
      prev = before;
      before = before.replace(/(^|\s)[&!]\S*$/, "$1").replace(/\s+$/, "");
    } while (before !== prev);
    if (before === "") return true;
    return /(?:^|\s)-$|:$|[[{,]$/.test(before);
  }
  if (before === "") return true;
  if (i > 0 && !/\s/.test(line[i - 1]) && !/[[{,]$/.test(before)) return false;
  return /(?:^|\s)-$|:$|[[{,]$/.test(before);
}

export function stripComment(line) {
  return scanLine(line).text;
}

/**
 * True when `line` leaves a quoted scalar open: YAML lets '…' / "…" span lines,
 * and the per-line scan cannot follow a reference into the continuation (whose
 * `#` would wrongly read as a comment), so such a line is unresolvable.
 */
export function opensMultilineQuote(line) {
  return scanLine(line).open;
}

/**
 * True when a double-quoted scalar on `line` uses a backslash escape: YAML
 * decodes `\\`, `\"`, `\x..` etc. before GitHub sees any `${{ }}` in it, and
 * the per-line scan does not model that decoding.
 */
export function hasDoubleQuotedEscape(line) {
  return scanLine(line).dqEscape;
}

/**
 * True when `line` (outside quoted scalars and comments) carries a YAML node
 * property or alias — an `&anchor`, `*alias` or `!tag` at a value/key start.
 * Anchors and aliases copy structure (and its credential references) between
 * jobs and environments, and tags change how scalars decode; the per-line scan
 * models none of that, so any of them fails closed (#2522, decision on
 * https://github.com/nanobpm/nano-bpm/pull/2524).
 */
export function hasNodeProperty(line) {
  const bare = bareStructure(line);
  if (/(?:^\s*(?:-\s+)*|:\s+)[&*!]/.test(bare)) return true;
  // `[`, `{` and `,` are flow indicators only inside a flow collection, i.e.
  // when the value itself opens one; in a plain scalar (`run: echo a, *.txt`)
  // they are ordinary text and must not fail closed.
  return opensFlowCollection(line) && /[[{,]\s*[&*!]/.test(bare);
}

// The line's YAML structure: quoted scalars and comments blanked, and
// `${{ … }}` (plain-scalar content, not flow YAML) blanked so `${{ !x }}`
// does not read as a tag after `{`.
function bareStructure(line) {
  return scanLine(line).bare.replace(/\$\{\{.*?\}\}/g, (m) => " ".repeat(m.length));
}

/** Does the line's node value itself open a flow collection (`- {…}`, `k: [`)? */
export function opensFlowCollection(line) {
  return /(?:^\s*(?:-\s+)*|:\s+)[[{]/.test(bareStructure(line));
}

function scanLine(line) {
  let q = null;
  let dqEscape = false;
  let bare = "";
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (q !== null) bare += " ";
    else if (!((c === "'" || c === '"') && valueStart(line, i)) && !(c === "#" && (i === 0 || /\s/.test(line[i - 1]))))
      bare += c;
    if (q === "'") {
      if (c === "'") {
        if (line[i + 1] === "'") i++;
        else q = null;
      }
    } else if (q === '"') {
      if (c === "\\") {
        dqEscape = true;
        i++;
      } else if (c === '"') q = null;
    } else if ((c === "'" || c === '"') && valueStart(line, i)) {
      q = c;
    } else if (c === "#" && (i === 0 || /\s/.test(line[i - 1]))) {
      return { text: line.slice(0, i).replace(/\s+$/, ""), open: false, dqEscape, bare };
    }
  }
  return { text: line, open: q !== null, dqEscape, bare };
}

/**
 * True when an expression uses the whole `vars`/`secrets` context rather than
 * a named member (`toJSON(secrets)`, `toJSON (vars)`, `fromJSON(x) || secrets`):
 * any context token inside `${{ }}` not followed by `.name` exposes names that
 * cannot be derived statically. Covers every function, with any whitespace.
 */
function wholeContextUse(line, implicitBody = false) {
  const exprs = [...line.matchAll(/\$\{\{([\s\S]*?)(?:\}\}|$)/g)].map((m) => m[1]);
  // A line of a block-scalar `if:` body is itself (part of) an implicit expression.
  if (implicitBody && !line.includes("${{")) exprs.push(line);
  // An `if:` without `${{ }}` is still an expression (implicit condition).
  const cond = line.match(/^\s*(?:-\s+)?(["']?)if\1\s*:\s*(.*)$/i);
  if (cond && !cond[2].includes("${{")) {
    let v = cond[2].trim();
    // A block-scalar condition (`if: >-` / `if: |`): its body lines are
    // checked as implicit expressions by the caller (`implicitBody`).
    if (/^[|>]/.test(v)) return false;
    // A quoted YAML scalar wraps the expression; unwrap it.
    if (/^".*"$/.test(v)) v = v.slice(1, -1);
    else if (/^'.*'$/.test(v)) v = v.slice(1, -1).replace(/''/g, "'");
    exprs.push(v);
  }
  for (const e of exprs) {
    // String literals ('...' with '' escapes) are data, not context references.
    const expr = e.replace(/'(?:[^']|'')*'/g, "''");
    if (/(?<![\w.-])(vars|secrets)\b(?!\s*\.\s*[A-Za-z_])(?!\s*\[)/i.test(expr)) return true;
  }
  return false;
}

/** A mapping value that opens a block scalar (`key: |`, `key: >-`, `- run: |2`). */
// The key may be plain (`run:`) or quoted (`"run":`, `'run':`) — same YAML key.
const BLOCK_SCALAR_RE = /^\s*(?:-\s+)?(?:"[^"]*"|'[^']*'|[^\s#'"][^:]*):\s*(?:[&!]\S*\s+)*[|>][-+0-9]*\s*$/;

const indentOf = (line) => line.match(/^ */)[0].length;

/**
 * Which lines are block-scalar BODY text (`run: |` contents). Such text is
 * scalar content, never YAML structure, and a `#` in it is not a YAML comment
 * (GitHub still evaluates `${{ }}` there), so it must not be comment-stripped.
 */
export function blockBodyMask(lines) {
  const mask = new Array(lines.length).fill(false);
  let blockIndent = null;
  for (let i = 0; i < lines.length; i++) {
    if (blockIndent !== null) {
      if (lines[i].trim() === "" || indentOf(lines[i]) > blockIndent) {
        mask[i] = true;
        continue;
      }
      blockIndent = null;
    }
    const line = stripComment(lines[i]);
    // The block belongs to the mapping KEY, so measure the key's column: for
    // `- run: |` that is after the dash, so a sibling `if:` ends the block.
    if (BLOCK_SCALAR_RE.test(line)) blockIndent = line.match(/^\s*(?:-\s+)?/)[0].length;
  }
  return mask;
}

/**
 * Per line: does it carry the opt-out marker in an actual trailing YAML
 * comment? Marker text inside a quoted or block scalar is content, not a
 * comment, so it never opts out. Single source for the derivation and the CI guard.
 */
export function optOutLines(yml) {
  const lines = yml.split("\n");
  const mask = blockBodyMask(lines);
  return lines.map((l, i) => !mask[i] && OPTIONAL_MARKER.test(l.slice(stripComment(l).length)));
}

/** Each line's YAML-significant text: comments stripped, except in block-scalar bodies. */
export function codeLines(yml) {
  const lines = yml.split("\n");
  const mask = blockBodyMask(lines);
  return lines.map((l, i) => (mask[i] ? l : stripComment(l)));
}

/**
 * Derive the credentials a workflow needs.
 * Returns { refs: [{ kind: "vars"|"secrets", name, environment|null, job|null, line }],
 *           unresolvable: [{ line, text, reason }] }.
 * `environment` is the static environment name of the job the reference sits in
 * (null outside a job or in a job without one).
 */
export function workflowCredentials(yml) {
  const lines = yml.split("\n");
  // Pass 1: map each line to its job and that job's environment.
  const jobOfLine = new Array(lines.length).fill(null);
  const envOfJob = new Map();
  const unresolvable = [];
  let inJobs = false;
  let job = null;
  let jobIndent = null;
  let propIndent = null; // indent of the current job's own properties
  // Only these job properties are evaluated AFTER the job enters its
  // environment. Every other job-level key (`if`, `runs-on`, `strategy`,
  // `concurrency`, `name`, `timeout-minutes`, `container`, `services`, ...)
  // is evaluated before it, so environment-level names cannot satisfy them.
  // Fail closed: an unlisted key is treated as pre-environment.
  const POST_ENV_KEYS = new Set(["steps", "env", "defaults", "outputs", "environment"]);
  const preRun = new Array(lines.length).fill(false);
  let inPreEnvKey = false;
  const inBlock = blockBodyMask(lines);
  const optOut = optOutLines(yml);
  for (let i = 0; i < lines.length; i++) {
    if (inBlock[i]) {
      // Inside a block scalar body: its text is never YAML structure.
      jobOfLine[i] = job;
      preRun[i] = inPreEnvKey;
      continue;
    }
    const line = stripComment(lines[i]);
    if (line.trim() === "") {
      jobOfLine[i] = job;
      continue;
    }
    const ind = indentOf(line);
    if (inPreEnvKey && (propIndent === null || ind <= propIndent)) inPreEnvKey = false;
    if (ind === 0) {
      inJobs = /^(["']?)jobs\1:\s*$/.test(line);
      // `jobs: &anchor` / `jobs: *alias` / inline: structure we do not parse — fail closed.
      if (!inJobs && /^(["']?)jobs\1\s*:\s*\S/.test(line)) {
        unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "unsupported jobs: header (anchor/alias/inline)" });
      }
      job = null;
      jobIndent = null;
    } else if (inJobs) {
      if (jobIndent === null) jobIndent = ind;
      if (ind === jobIndent) {
        const m = line.match(/^\s*(["']?)([A-Za-z0-9_-]+)\1:\s*$/);
        job = m ? m[2] : null;
        propIndent = null;
        // `publish: &anchor` / `other: *alias` / inline mapping: not parsed — fail closed.
        if (!m && /^\s*(["']?)[A-Za-z0-9_-]+\1\s*:\s*\S/.test(line)) {
          unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "unsupported job header (anchor/alias/inline)" });
        }
      } else if (job && ind > jobIndent) {
        if (propIndent === null) propIndent = ind;
        if (ind === propIndent) {
          const k = line.match(/^\s*(["']?)([A-Za-z0-9_-]+)\1\s*:/);
          inPreEnvKey = !(k && POST_ENV_KEYS.has(k[2]));
        }
        // Quoted keys (`"environment":`) are the same YAML key.
        const m = line.match(/^(\s*)(["']?)environment\2\s*:\s*(.*)$/);
        if (m && m[1].length === propIndent && !envOfJob.has(job)) {
          // Only the job-level key: nested `env:`/`with:`/step mappings are deeper.
          let value = m[3].trim();
          if (value === "") {
            for (let j = i + 1; j < lines.length; j++) {
              const l = stripComment(lines[j]);
              if (l.trim() === "") continue;
              if (indentOf(l) <= m[1].length) break;
              const n = l.match(/^\s*(["']?)name\1\s*:\s*(.+)$/);
              if (n) {
                value = n[2].trim();
                break;
              }
            }
          }
          if (/^[|>]/.test(value)) {
            unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: `block-scalar environment for job ${job}` });
            envOfJob.set(job, null);
            jobOfLine[i] = job;
            continue;
          }
          value = value.replace(/^(['"])(.*)\1$/, "$2");
          if (!value || value.includes("${{")) {
            unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: `dynamic environment for job ${job}` });
            envOfJob.set(job, null);
          } else {
            envOfJob.set(job, value);
          }
        }
      }
    }
    jobOfLine[i] = job;
    preRun[i] = inPreEnvKey;
  }
  // Pass 2: collect references.
  const refs = [];
  let inIfBody = false; // inside the body of a block-scalar `if:` condition
  for (let i = 0; i < lines.length; i++) {
    const line = inBlock[i] ? lines[i] : stripComment(lines[i]);
    if (!inBlock[i]) inIfBody = /^\s*(?:-\s+)?(["']?)if\1\s*:\s*[|>]/i.test(line);
    if (/\b(vars|secrets)\s*\[/i.test(line) || wholeContextUse(line, inBlock[i] && inIfBody) ||
      // Object filters (`secrets.*`) expose names that cannot be derived statically.
      /(?<![\w.-])(vars|secrets)\s*\.\s*\*/i.test(line)) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "dynamic vars/secrets lookup" });
    }
    // Quoted `"inherit"` / `'inherit'` are the same YAML scalar.
    if (/^\s*(["']?)secrets\1\s*:\s*(["']?)inherit\2\s*$/i.test(line)) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "secrets: inherit (names not visible)" });
    }
    // An expression split across lines (folded scalar) cannot be read per
    // line: fail closed rather than miss the reference it hides.
    if ((line.match(/\$\{\{/g) || []).length !== (line.match(/\}\}/g) || []).length) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "multi-line ${{ }} expression" });
    }
    // A reference the workflow deliberately tolerates being unset (it guards
    // on it) opts out with a trailing `# release-preflight: optional` marker.
    if (!inBlock[i] && opensMultilineQuote(lines[i])) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "multi-line quoted scalar" });
    }
    // A backslash escape in a double-quoted scalar next to an expression: the
    // escape is decoded before the expression is read, which this scanner does
    // not model — fail closed rather than misread the reference. Key on `{{`,
    // or an escaped `$`/`{`, not `${{`: the escape can spell the expression's
    // own delimiters (`\u0024{{`, `\x24{{`, `$\x7b{`).
    if ((!inBlock[i] && (line.includes("{{") || /\\(?:x(?:24|7[bB])|u00(?:24|7[bB])|U000000(?:24|7[bB]))/.test(line)) &&
      hasDoubleQuotedEscape(lines[i])) ||
      // An `if:` value is an implicit expression even without `{{`: any escape
      // can spell `vars`/`secrets` (`\u0076ars`), so fail closed on all of them.
      (!inBlock[i] && /^\s*(?:-\s+)?(["']?)if\1\s*:/i.test(line) && hasDoubleQuotedEscape(lines[i]))) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "escaped double-quoted scalar with ${{ }}" });
    }
    // A plain (unquoted, non-block) `if:` scalar continues onto any following
    // line indented deeper than its key: YAML folds those into one implicit
    // expression the per-line scan cannot read — fail closed.
    const plainIf = !inBlock[i] && line.match(/^(\s*(?:-\s+)?)(["']?)if\2\s*:\s*([^\s|>"'].*)?$/i);
    // An empty-valued `if:` whose scalar starts on the next line counts too.
    if (plainIf) {
      let k = i + 1;
      while (k < lines.length && (lines[k].trim() === "" || /^\s*#/.test(lines[k]))) k++;
      if (k < lines.length && indentOf(lines[k]) > plainIf[1].length) {
        unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "multi-line plain if: scalar" });
      }
    }
    // A flow collection (`- {if: …, run: …}`, `steps: [{if: …}]`) carries
    // its `if:` key mid-line, where the per-line `if:` checks above never
    // look: its implicit condition goes unread, so fail closed.
    if (!inBlock[i] && opensFlowCollection(lines[i]) && /[{,]\s*(["']?)if\1\s*:/i.test(line)) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "flow-style if: condition (not modelled)" });
    }
    if (!inBlock[i] && hasNodeProperty(lines[i])) {
      unresolvable.push({ line: i + 1, text: lines[i].trim(), reason: "YAML anchor/alias/tag (not modelled)" });
    }
    if (optOut[i]) continue;
    // Contexts and credential names are case-insensitive in GitHub Actions
    // (names are stored upper-case): normalise both so `SECRETS.key` matches.
    for (const m of line.matchAll(/(?<![\w.-])(vars|secrets)\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)/gi)) {
      const kind = m[1].toLowerCase();
      const name = m[2].toUpperCase();
      if (kind === "secrets" && BUILTIN_SECRETS.has(name)) continue;
      const j = jobOfLine[i];
      // A job-level `if:` runs before the environment: repo/org names only.
      const environment = j && !preRun[i] ? (envOfJob.get(j) ?? null) : null;
      refs.push({ kind, name, job: j, environment, line: i + 1 });
    }
  }
  return { refs, unresolvable };
}

/** Deduplicated requirements across workflows: [{ kind, name, environment, workflows: [...] }]. */
export function requiredCredentials(workflows) {
  const byKey = new Map();
  for (const [file, yml] of Object.entries(workflows)) {
    for (const r of workflowCredentials(yml).refs) {
      const key = `${r.kind}\0${r.name}\0${r.environment ?? ""}`;
      if (!byKey.has(key)) byKey.set(key, { kind: r.kind, name: r.name, environment: r.environment, workflows: [] });
      const e = byKey.get(key);
      if (!e.workflows.includes(file)) e.workflows.push(file);
    }
  }
  return [...byKey.values()].sort((a, b) =>
    `${a.environment ?? ""}${a.kind}${a.name}`.localeCompare(`${b.environment ?? ""}${b.kind}${b.name}`),
  );
}

/**
 * Which requirements are not satisfied. `available` is
 * { repo: { vars: Set, secrets: Set }, org: { vars, secrets }, env: Map<name, { vars, secrets }> }.
 * A job with an environment sees that environment's, the repo's and the org's
 * names; a job without one sees the repo's and the org's.
 */
export function missingCredentials(required, available) {
  const has = (scope, kind, name) =>
    Boolean(scope && scope[kind] && [...scope[kind]].some((n) => n.toUpperCase() === name.toUpperCase()));
  return required.filter((r) => {
    if (has(available.repo, r.kind, r.name) || has(available.org, r.kind, r.name)) return false;
    if (r.environment && has(available.env.get(r.environment), r.kind, r.name)) return false;
    return true;
  });
}

/** Human-readable report of what is missing and where to set it. */
export function formatMissing(missing, repo) {
  const lines = missing.map((m) => {
    const what = m.kind === "vars" ? "variable" : "secret";
    const where = m.environment
      ? `environment "${m.environment}" (https://github.com/${repo}/settings/environments)`
      : `repository Actions ${what}s (https://github.com/${repo}/settings/${m.kind === "vars" ? "variables" : "secrets"}/actions)`;
    return `  - ${what} ${m.name} -> set it on ${where}; used by ${m.workflows.join(", ")}`;
  });
  return `release pre-flight: ${missing.length} required credential(s) missing:\n${lines.join("\n")}`;
}

// --- gh ---------------------------------------------------------------------

function ghNames(path, field) {
  let out;
  try {
    out = execFileSync("gh", ["api", "--paginate", path, "--jq", `.${field}[].name`], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
  } catch (e) {
    const err = (e.stderr || e.message || "").toString().trim();
    if (/HTTP 404/.test(err)) return new Set();
    throw new Error(`gh api ${path} failed (need repo admin to list secrets/variables): ${err}`);
  }
  return new Set(out.split("\n").map((s) => s.trim()).filter(Boolean));
}

function scopeNames(base) {
  return { vars: ghNames(`${base}/variables`, "variables"), secrets: ghNames(`${base}/secrets`, "secrets") };
}

/** Fetch the configured names (never values) for the environments `required` uses. */
export function fetchAvailable(repo, required) {
  const env = new Map();
  for (const e of new Set(required.map((r) => r.environment).filter(Boolean))) {
    env.set(e, scopeNames(`repos/${repo}/environments/${encodeURIComponent(e)}`));
  }
  const org = {
    vars: ghNames(`repos/${repo}/actions/organization-variables`, "variables"),
    secrets: ghNames(`repos/${repo}/actions/organization-secrets`, "secrets"),
  };
  return { repo: scopeNames(`repos/${repo}/actions`), org, env };
}

function currentRepo() {
  return execFileSync("gh", ["repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner"], {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
}

/** Read the named workflow files (default: every release workflow). */
export function readReleaseWorkflows(root, files = null) {
  const dir = join(root, ".github/workflows");
  const names = files ?? readdirSync(dir).filter((f) => RELEASE_WORKFLOW_RE.test(f));
  // Follow local reusable-workflow calls (`uses: ./.github/workflows/x.yml`)
  // transitively: a called workflow's vars/secrets are requirements of the
  // caller too, or a client-only pre-flight would miss them (#2683).
  const out = {};
  const queue = [...names];
  while (queue.length) {
    const f = queue.shift();
    if (f in out) continue;
    const yml = readFileSync(join(dir, f), "utf8");
    out[f] = yml;
    for (const m of yml.matchAll(/^\s*uses:\s*["']?\.\/\.github\/workflows\/([^"'\s@]+)["']?\s*(?:#.*)?$/gm)) {
      queue.push(m[1]);
    }
  }
  return out;
}

/**
 * Run the pre-flight for `files` (workflow file names). Throws with the list
 * of missing names; returns the satisfied requirements.
 */
export function preflight({ root, files = null, repo = null, log = console.log }) {
  const workflows = readReleaseWorkflows(root, files);
  for (const [f, yml] of Object.entries(workflows)) {
    const { unresolvable } = workflowCredentials(yml);
    if (unresolvable.length) {
      throw new Error(
        `release pre-flight cannot derive ${f}'s credentials: ` +
          unresolvable.map((u) => `line ${u.line} (${u.reason})`).join("; "),
      );
    }
  }
  const required = requiredCredentials(workflows);
  if (required.length === 0) return required;
  const r = repo ?? currentRepo();
  const missing = missingCredentials(required, fetchAvailable(r, required));
  if (missing.length) throw new Error(formatMissing(missing, r));
  log(`release pre-flight: all ${required.length} required variable(s)/secret(s) exist`);
  return required;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const args = process.argv.slice(2);
  const files = [];
  let repo = null;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--workflow") files.push(args[++i]);
    else if (args[i] === "--repo") repo = args[++i];
    else {
      console.error(`release-preflight: unknown argument ${args[i]}`);
      process.exit(2);
    }
  }
  try {
    preflight({ root: resolve(dirname(fileURLToPath(import.meta.url)), ".."), files: files.length ? files : null, repo });
  } catch (e) {
    console.error(e.message);
    process.exit(1);
  }
}
