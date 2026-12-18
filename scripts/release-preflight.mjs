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
// Parsing uses the `yaml` package (scripts/package.json): run
// `npm ci --prefix scripts` once (`make release-tags` does it for you).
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

import { LineCounter, isAlias, isMap, isScalar, isSeq, parseDocument, visit } from "yaml";

/** Provided by the Actions runtime; never configured by a human. */
export const BUILTIN_SECRETS = new Set(["GITHUB_TOKEN"]);

/** Comment text (after `#`) marking a reference whose absence the workflow tolerates. */
export const OPTIONAL_MARKER = /^\s*release-preflight:\s*optional\b/;

/** Release workflows: the files the derivation covers. */
export const RELEASE_WORKFLOW_RE = /^(release|publish)-.*\.ya?ml$/;

// Parsing (#2559): workflows are read with a real YAML parser (`yaml`), so
// quoting, escapes, block/flow scalars and comments are decoded exactly as
// GitHub decodes them, instead of by a hand-rolled per-line scanner. What the
// derivation still cannot attribute statically fails closed (`unresolvable`):
// parse errors, anchors/aliases/tags (they copy structure between jobs),
// dynamic `environment:`, `secrets: inherit`, whole-context and indexed
// `vars`/`secrets` use, and unterminated `${{`.

// Only these job properties are evaluated AFTER the job enters its
// environment. Every other job-level key (`if`, `runs-on`, `strategy`,
// `concurrency`, `name`, `timeout-minutes`, `container`, `services`, ...)
// is evaluated before it, so environment-level names cannot satisfy them.
// Fail closed: an unlisted key is treated as pre-environment.
const POST_ENV_KEYS = new Set(["steps", "env", "defaults", "outputs", "environment"]);

/** A named member reference: `vars.X`, `SECRETS . y`. */
const MEMBER_RE = /(?<![\w.-])(vars|secrets)\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)/gi;

/**
 * Index of the `}}` closing an expression that starts at `from`, skipping
 * single-quoted string literals ('' escapes a quote): `format('}}', x)` does
 * not end the expression. -1 when unterminated (including an open literal).
 */
export function closingDelimiter(text, from) {
  let inStr = false;
  for (let i = from; i < text.length; i++) {
    const c = text[i];
    if (inStr) {
      if (c === "'") {
        if (text[i + 1] === "'") i++;
        else inStr = false;
      }
    } else if (c === "'") inStr = true;
    else if (c === "}" && text[i + 1] === "}") return i;
  }
  return -1;
}

/** The expressions GitHub evaluates in a string value; null when a `${{` is unterminated. */
function expressionsOf(text, implicit) {
  const out = [];
  const re = /\$\{\{/g;
  let m;
  while ((m = re.exec(text))) {
    const close = closingDelimiter(text, m.index + 3);
    if (close < 0) return null;
    out.push({ expr: text.slice(m.index + 3, close), at: m.index + 3 });
    re.lastIndex = close + 2;
  }
  // An `if:` without `${{ }}` is still an expression (implicit condition).
  if (implicit && out.length === 0) out.push({ expr: text, at: 0 });
  return out;
}

/** Context use whose names cannot be derived statically: `secrets[x]`, `toJSON(vars)`, `secrets.*`. */
function dynamicContextUse(expr) {
  // String literals ('...' with '' escapes) are data, not context references.
  const e = expr.replace(/'(?:[^']|'')*'/g, (s) => " ".repeat(s.length));
  return /(?<![\w.-])(vars|secrets)\b(?!\s*\.\s*[A-Za-z_])/i.test(e);
}

const scalarText = (n) => (isScalar(n) && n.value !== null && n.value !== undefined ? String(n.value) : null);

/**
 * Derive the credentials a workflow needs.
 * Returns { refs: [{ kind: "vars"|"secrets", name, environment|null, job|null, line }],
 *           skipped: [{ kind, name, line, reason }],
 *           unresolvable: [{ line, text, reason }] }.
 * `environment` is the static environment name of the job the reference sits in
 * (null outside a job, in a job without one, or in a pre-environment job key).
 * `skipped` are mentions that are not requirements (builtin, opted out, or
 * outside any `${{ }}` expression).
 */
export function workflowCredentials(yml) {
  const lineCounter = new LineCounter();
  const doc = parseDocument(yml, { lineCounter, uniqueKeys: true, strict: true });
  const refs = [];
  const skipped = [];
  const unresolvable = [];
  const lineOf = (node, offset = 0) => (node?.range ? lineCounter.linePos(node.range[0]).line + offset : 0);
  const fail = (node, reason) => {
    const line = lineOf(node);
    unresolvable.push({ line, text: (yml.split("\n")[line - 1] ?? "").trim(), reason });
  };
  for (const e of doc.errors) {
    const line = e.linePos?.[0]?.line ?? 0;
    unresolvable.push({ line, text: (yml.split("\n")[line - 1] ?? "").trim(), reason: `YAML parse error: ${e.code}` });
  }
  if (doc.errors.length) return { refs, skipped, unresolvable };

  // Anchors, aliases and explicit tags copy structure (and its credential
  // references) between jobs and environments, or change how scalars decode.
  visit(doc, {
    Node(_, n) {
      if (isAlias(n) || n.anchor || n.tag) fail(n, "YAML anchor/alias/tag (not modelled)");
    },
  });

  // `secrets: inherit` passes every secret to a called workflow: names not visible.
  const checkInherit = (key, value) => {
    if (key !== null && /^secrets$/i.test(key) && /^inherit$/i.test(scalarText(value) ?? "")) {
      fail(value, "secrets: inherit (names not visible)");
    }
  };

  // Every string scalar (keys too), with the job context it sits in.
  const scan = (node, ctx, implicitIf = false) => {
    if (!node) return;
    if (isMap(node)) {
      for (const pair of node.items) {
        const key = scalarText(pair.key);
        if (pair.key && !isScalar(pair.key)) fail(pair.key, "non-scalar mapping key");
        else scan(pair.key, ctx);
        checkInherit(key, pair.value);
        scan(pair.value, ctx, key !== null && /^if$/i.test(key));
      }
    } else if (isSeq(node)) {
      for (const item of node.items) scan(item, ctx);
    } else if (isScalar(node) && typeof node.value === "string") {
      collect(node, ctx, implicitIf);
    }
  };

  const collect = (node, ctx, implicitIf) => {
    const text = node.value;
    const optional = typeof node.comment === "string" && OPTIONAL_MARKER.test(node.comment);
    const exprs = expressionsOf(text, implicitIf);
    if (exprs === null) {
      fail(node, "unterminated ${{ }} expression");
      return;
    }
    const inExpr = new Set();
    for (const { expr, at } of exprs) {
      if (dynamicContextUse(expr)) fail(node, "dynamic vars/secrets lookup");
      for (const m of expr.matchAll(MEMBER_RE)) {
        inExpr.add(at + m.index);
        const kind = m[1].toLowerCase();
        // Contexts and credential names are case-insensitive in GitHub Actions
        // (names are stored upper-case): normalise both so `SECRETS.key` matches.
        const name = m[2].toUpperCase();
        // A block scalar's body starts on the line after its `|`/`>` header.
        const header = node.type === "BLOCK_LITERAL" || node.type === "BLOCK_FOLDED" ? 1 : 0;
        const line = lineOf(node, header + (text.slice(0, at + m.index).match(/\n/g) || []).length);
        if (kind === "secrets" && BUILTIN_SECRETS.has(name)) skipped.push({ kind, name, line, reason: "builtin" });
        else if (optional) skipped.push({ kind, name, line, reason: "optional" });
        else refs.push({ kind, name, job: ctx.job, environment: ctx.environment, line });
      }
    }
    for (const m of text.matchAll(MEMBER_RE)) {
      if (!inExpr.has(m.index)) {
        skipped.push({ kind: m[1].toLowerCase(), name: m[2].toUpperCase(), line: lineOf(node), reason: "not in an expression" });
      }
    }
  };

  const root = doc.contents;
  if (!isMap(root)) {
    if (root) fail(root, "workflow is not a mapping");
    return { refs, skipped, unresolvable };
  }
  const none = { job: null, environment: null };
  for (const pair of root.items) {
    scan(pair.key, none);
    if (scalarText(pair.key) !== "jobs") {
      scan(pair.value, none);
      continue;
    }
    if (!isMap(pair.value)) {
      fail(pair.value ?? pair.key, "unsupported jobs: value (not a mapping)");
      scan(pair.value, none);
      continue;
    }
    for (const jobPair of pair.value.items) {
      const job = scalarText(jobPair.key);
      scan(jobPair.key, none);
      if (!isMap(jobPair.value)) {
        fail(jobPair.value ?? jobPair.key, `unsupported job ${job} (not a mapping)`);
        scan(jobPair.value, { job, environment: null });
        continue;
      }
      const environment = jobEnvironment(jobPair.value, job, fail);
      for (const prop of jobPair.value.items) {
        const key = scalarText(prop.key);
        const post = key !== null && POST_ENV_KEYS.has(key);
        const ctx = { job, environment: post ? environment : null };
        checkInherit(key, prop.value);
        scan(prop.key, ctx);
        scan(prop.value, ctx, key !== null && /^if$/i.test(key));
      }
    }
  }
  refs.sort((a, b) => a.line - b.line);
  return { refs, skipped, unresolvable };
}

/** The static environment name of a job, or null (reported unresolvable when dynamic). */
function jobEnvironment(jobMap, job, fail) {
  const env = jobMap.items.find((p) => scalarText(p.key) === "environment");
  if (!env) return null;
  let node = env.value;
  if (isMap(node)) node = node.get("name", true);
  const value = scalarText(node);
  if (!value || value.includes("${{") || value !== value.trim()) {
    fail(node ?? env.key, `dynamic environment for job ${job}`);
    return null;
  }
  return value;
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

/** File names of the local reusable workflows a workflow's jobs call (`uses: ./.github/workflows/x.yml`). */
export function localReusableWorkflows(yml) {
  const jobs = parseDocument(yml).get("jobs");
  if (!isMap(jobs)) return [];
  const out = [];
  for (const { value } of jobs.items) {
    const uses = isMap(value) ? value.get("uses") : null;
    const m = typeof uses === "string" ? uses.match(/^\.\/\.github\/workflows\/([^@\s]+)$/) : null;
    if (m) out.push(m[1]);
  }
  return out;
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
    queue.push(...localReusableWorkflows(yml));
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
