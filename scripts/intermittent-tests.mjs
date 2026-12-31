#!/usr/bin/env node
// Intermittent-test watcher (#2528).
//
// A test that fails 1 time in N disappears on the next push: the branch goes
// green on a later commit and nobody looks at the red run again. A new push then
// works like a test retry, which AGENTS.md forbids ("No Test Retries", "No Such
// Thing as Flaky Tests"). This watcher makes every test failure on any branch
// visible and tracked:
//
// 1. Collect: on every failed workflow run, parse the failing tests from the run
//    logs (cargo-nextest `FAIL [...]` lines, node:test TAP `not ok` entries) and
//    from any JUnit report artifact (`junit*`).
// 2. Classify: when the change under test (the PR diff, else the head commit)
//    touches the test's file or the code it tests, the failure is most likely
//    the change's own work in progress and is skipped. Otherwise it is a
//    suspected intermittent failure.
// 3. Group, recur, dedupe (#3659): a run with many suspects (or suspects in
//    several files) is a run-level breakage of its branch and files nothing; a
//    first sighting waits in a candidate ledger until it fails on a second
//    branch or on the default branch; tests promoted with identical run lists
//    share one issue. See planRun.
// 4. Track: one issue per test, labelled `intermittent-test`, keyed by the
//    test's full name in a hidden marker, listing every failing run (URL,
//    branch, SHA). A second failure appends to the same issue. Issues are never
//    closed automatically: a fix PR with a red/green reproduction closes them.
// 5. List: `list` prints the open `intermittent-test` issues, for the nwf
//    operator and the stalled-PR check.
// 6. Gate (#2531): `gate` reports every open `intermittent-test` issue older
//    than --max-age-days (default 3), counted from its creation or its latest
//    reopen (#4533), except the issues the PR itself closes, so the fix can
//    always merge. It is REPORT-ONLY (warning annotation + job
//    summary, exit 0) unless `--enforce true` (CI: the repo variable
//    INTERMITTENT_GATE_ENFORCE=true); only then does an overdue issue, or an
//    unreadable issue list, fail the check.
//
// This file is the ONE implementation. Other repositories adopt it by
// reference through the reusable workflow
// .github/workflows/intermittent-test-watcher.yml (`workflow_call`), never by
// copying it.
//
// Usage:
//   node scripts/intermittent-tests.mjs run --repo OWNER/NAME --run-id ID [--drain-days N] [--dry-run]
//   node scripts/intermittent-tests.mjs backfill --repo OWNER/NAME --since YYYY-MM-DD [--workflow NAME] [--dry-run]
//   node scripts/intermittent-tests.mjs list --repo OWNER/NAME
//   node scripts/intermittent-tests.mjs gate --repo OWNER/NAME [--pr N] [--event NAME] [--head-ref REF] [--max-age-days 3] [--enforce true|false]
// `gh` must be authenticated (GH_TOKEN) with actions:read and issues:write.
import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";
import { appendFileSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

export const LABEL = "intermittent-test";
export const markerFor = (name) => `<!-- intermittent-test: ${name} -->`;
// Anchored to the whole line and greedy: a name containing ` -->` keeps its
// full identity instead of collapsing to its prefix (#2965).
const MARKER_RE = /^<!-- intermittent-test: (.+) -->$/m;
const RUNS_BEGIN = "<!-- runs:begin -->";
const RUNS_END = "<!-- runs:end -->";

// ---------------------------------------------------------------------------
// Collect
// ---------------------------------------------------------------------------

// GitHub `--log` lines are `<job>\t<step>\t<timestamp> <text>`; plain logs are
// `<timestamp> <text>` or just `<text>`. Return the text only.
export function stripLogPrefix(line) {
  const tabbed = line.split("\t");
  let text = tabbed[tabbed.length - 1];
  text = text.replace(/^\uFEFF?\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ?/, "");
  return text;
}

/**
 * Failing tests in a cargo-nextest log. nextest prints each failure as
 * `FAIL [   3.850s] (12/99) <binary-id> <test-name>` (the `(n/m)` counter is
 * optional) and repeats it in the final summary, so results are de-duplicated.
 * TIMEOUT and SIG* (crash) terminations are failures too.
 */
export function parseNextestLog(log) {
  const out = new Map();
  const re = /^\s*(?:FAIL|TIMEOUT|SIG[A-Z]+|ABORT|LEAK-FAIL)\s+\[\s*[\d.]+m?s\]\s+(?:\(\s*\d+\/\d+\)\s+)?(\S+)\s+(\S+)\s*$/;
  for (const raw of log.split("\n")) {
    // CI forces colour (CARGO_TERM_COLOR): an unstripped line was never
    // matched, so the failure lost its binary id (#2680).
    const m = stripAnsi(stripLogPrefix(raw)).match(re);
    if (!m) continue;
    const [, binary, test] = m;
    const name = `${binary} ${test}`;
    if (!out.has(name)) out.set(name, { name, framework: "nextest", binary, test, file: null });
  }
  return [...out.values()];
}

/**
 * Failing leaf tests in a node:test TAP log (the default reporter in CI).
 * A `not ok N - <name>` entry is followed by a YAML block with `location` and
 * `failureType`; parents whose only failure is a failing subtest
 * (`failureType: 'subtestsFailed'`) are not reported, their failing leaf is.
 * Nested subtests are indented; the reported name joins the ancestry with
 * " > " so a leaf name stays unique.
 */
export function parseNodeTapLog(log, { repoRoot } = {}) {
  const lines = log.split("\n").map(stripLogPrefix);
  const out = new Map();
  const stack = []; // stack[depth] = subtest name
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const sub = line.match(/^(\s*)# Subtest: (.*)$/);
    if (sub) {
      const depth = Math.floor(sub[1].length / 4);
      stack.length = depth;
      stack[depth] = relativeTestFile(unescapeTap(sub[2].trim()), repoRoot);
      continue;
    }
    const m = line.match(/^(\s*)not ok \d+ - (.*?)(?:\s+#\s+(?:SKIP|TODO).*)?$/);
    if (!m) continue;
    const indent = m[1].length;
    const depth = Math.floor(indent / 4);
    let location = null;
    let failureType = null;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      const bodyIndent = l.match(/^(\s*)/)[1].length;
      if (l.trim() === "...") break;
      if (bodyIndent < indent + 2 && l.trim() !== "---") break;
      const loc = l.match(/^\s*location:\s*'?(.*?)'?\s*$/);
      if (loc && location === null) location = loc[1];
      const ft = l.match(/^\s*failureType:\s*'?(.*?)'?\s*$/);
      if (ft && failureType === null) failureType = ft[1];
    }
    if (failureType === "subtestsFailed") continue;
    const ancestry = stack.slice(0, depth).filter(Boolean);
    // TAP escapes `#` and `\\` in names; a whole-file failure is named by its
    // absolute path, which is made repo-relative so it is stable across runners.
    const leaf = relativeTestFile(unescapeTap(m[2].trim()), repoRoot);
    const name = [...ancestry, leaf].join(" > ");
    const file = location
      ? relativeTestFile(location.replace(/:\d+:\d+$/, ""), repoRoot)
      : /^[\w./-]+\.[cm]?[jt]s$/.test(leaf)
        ? leaf
        : null;
    if (!out.has(name)) out.set(name, { name, framework: "node", file });
  }
  return [...out.values()];
}

export const unescapeTap = (s) => s.replace(/\\([#\\])/g, "$1");

// A runner checkout prefix → the repo-relative path (#2680): GitHub-hosted
// `/home/runner/work/<r>/<r>/`, container jobs `/__w/<r>/<r>/`, self-hosted
// `<anything>/_work/<r>/<r>/`, Windows `D:\a\<r>\<r>\`.
const CHECKOUT_PREFIX = /^(?:\/home\/runner\/work|\/__w|.*\/_work|[A-Za-z]:\/a)\/[^/]+\/[^/]+\/(.+)$/;

// `/home/runner/work/<repo>/<repo>/a/b.test.mjs` → `a/b.test.mjs`.
export function relativeTestFile(path, repoRoot) {
  const p = String(path).replace(/^file:\/\//, "").replace(/^\/([A-Za-z]:\/)/, "$1");
  const fwd = /^[A-Za-z]:\\/.test(p) ? p.replace(/\\/g, "/") : p;
  if (repoRoot && fwd.startsWith(`${repoRoot}/`)) return fwd.slice(repoRoot.length + 1);
  const gha = fwd.match(CHECKOUT_PREFIX);
  if (gha) return gha[1];
  return fwd;
}

/** Whether a path (or a test-name segment) is still absolute: no repo-relative identity. */
export const isAbsolutePath = (p) => typeof p === "string" && (/^\//.test(p) || /^[A-Za-z]:[\\/]/.test(p) || /^file:\/\//.test(p));

/**
 * A failure's ONE identity (#2680): every path in its name and file made
 * repo-relative, so the JUnit report and the log name a whole-file failure
 * the same way. A path that stays absolute is kept, and classify then fails
 * closed on it (an identity it cannot tie to the change is never a suspect).
 */
export function canonicalTest(t) {
  const segs = String(t.name).split(" > ").map((s) => (isAbsolutePath(s) ? relativeTestFile(s) : s));
  const name = t.framework === "nextest" ? t.name : segs.join(" > ");
  const file = t.file ? relativeTestFile(t.file) : t.file;
  return { ...t, name, file };
}

const decodeXml = (s) =>
  s
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(Number(d)))
    .replace(/&amp;/g, "&");

function xmlAttrs(tag) {
  const attrs = {};
  for (const m of tag.matchAll(/([\w:-]+)\s*=\s*("([^"]*)"|'([^']*)')/g)) {
    attrs[m[1]] = decodeXml(m[3] ?? m[4] ?? "");
  }
  return attrs;
}

/**
 * Failing test cases in a JUnit XML report (nextest `[profile.*.junit]`,
 * `node --test --test-reporter=junit`). A `<testcase>` failed when it has a
 * `<failure>` or `<error>` child.
 * - nextest: the report is `<testsuites name="nextest-run">` (or the classname
 *   is a `crate::target` binary id); the case is `classname` = binary id and
 *   `name` = test path — the same identity and fields as `parseNextestLog`,
 *   including library binaries whose id has no `::`.
 * - node:test: nested `describe`s become nested `<testsuite>`s; the name joins
 *   that ancestry with " > ", the same identity as `parseNodeTapLog`.
 */
export function parseJunit(xml) {
  const out = new Map();
  const nextestReport = /<testsuites\b[^>]*\bname\s*=\s*["']nextest-run["']/.test(xml);
  const suites = [];
  const re = /<(\/?)(testsuite|testcase)\b([^>]*?)(\/?)>/g;
  let m;
  while ((m = re.exec(xml))) {
    const [, close, tag, attrText, selfClose] = m;
    if (tag === "testsuite") {
      if (close) suites.pop();
      else if (!selfClose) suites.push(xmlAttrs(attrText).name ?? "");
      continue;
    }
    if (close) continue;
    let body = "";
    if (!selfClose) {
      const end = xml.indexOf("</testcase>", re.lastIndex);
      body = end < 0 ? xml.slice(re.lastIndex) : xml.slice(re.lastIndex, end);
      if (end >= 0) re.lastIndex = end + "</testcase>".length;
    }
    if (!/<(failure|error)\b/.test(body)) continue;
    const a = xmlAttrs(attrText);
    const nextest = !a.file && !!a.classname && (nextestReport || a.classname.includes("::"));
    let t;
    if (nextest) {
      const name = `${a.classname} ${a.name}`;
      t = { name, framework: "nextest", binary: a.classname, test: a.name, file: null };
    } else if (a.file) {
      const name = [...suites.filter(Boolean), a.name].join(" > ");
      t = { name, framework: "junit", file: relativeTestFile(a.file) };
    } else {
      const name = a.classname && a.classname !== a.name ? `${a.classname} > ${a.name}` : a.name;
      // Playwright's junit reporter names the spec file in `classname`.
      // Maven Surefire names the Java class (`io.x.FooTest`, `io.x.FooTest$Inner`):
      // its source path, matched by suffix against `src/test/java/...`.
      const java = a.classname && /^[a-z_][\w]*(\.[a-z_][\w]*)*\.[A-Z][\w$]*$/.test(a.classname);
      const file = !a.classname
        ? null
        : /\.(spec|test)\.[cm]?[jt]sx?$/.test(a.classname)
          ? relativeTestFile(a.classname)
          : java
            ? `${a.classname.replace(/\$.*$/, "").replace(/\./g, "/")}.java`
            : null;
      t = { name, framework: "junit", file };
    }
    if (!out.has(t.name)) out.set(t.name, t);
  }
  return [...out.values()];
}

/** Failing tests in plain `cargo test` output (`test a::b ... FAILED`). */
export function parseCargoTestLog(log) {
  const out = new Map();
  for (const raw of log.split("\n")) {
    const m = stripAnsi(stripLogPrefix(raw)).match(/^\s*test (\S+) \.\.\. FAILED\s*$/);
    if (m && !out.has(m[1])) out.set(m[1], { name: m[1], framework: "cargo", binary: null, test: m[1], file: null });
  }
  return [...out.values()];
}

// GitHub's downloaded logs spell ESC as the two characters `^[` (#2680).
const stripAnsi = (s) => s.replace(/(?:\u001b|\^\[)\[[0-9;]*m/g, "");

/**
 * Failing tests in node:test's `spec` reporter output (Node 24's default on a
 * TTY-less run with --test-reporter=spec). Its closing `✖ failing tests:`
 * section lists each failure as `test at <file>:<l>:<c>` then `✖ <name> (<ms>)`.
 */
export function parseNodeSpecLog(log, { repoRoot } = {}) {
  const lines = log.split("\n").map((l) => stripAnsi(stripLogPrefix(l)));
  const out = new Map();
  // The closing section names only the leaf, so recover each failure's suite
  // ancestry from the indented tree above it (`▶ suite` / `  ✖ leaf (1.2ms)`),
  // keyed by the exact `leaf (duration)` text, to match the TAP/JUnit identity.
  // `runLogs` concatenates every failed job, so a log may hold several
  // reports: each `failing tests:` section resolves against the tree printed
  // since the previous section only (ancestry and stack reset per report).
  let ancestry = new Map();
  const stack = [];
  const header = /^\s*\u2716 failing tests:\s*$/;
  const testAt = /^\s*test at (.+?):\d+:\d+\s*$/;
  let inSummary = false;
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i];
    if (header.test(l)) {
      inSummary = true;
      continue;
    }
    const at = l.match(testAt);
    if (at) {
      const n = (lines[i + 1] ?? "").match(/^\s*\u2716 ((.*?)(?: \([\d.]+m?s\))?)\s*$/);
      if (!n) continue;
      i++;
      if (!inSummary) continue;
      const name = [...(ancestry.get(n[1]) ?? []), n[2]].join(" > ");
      if (!out.has(name)) out.set(name, { name, framework: "node", file: relativeTestFile(at[1], repoRoot) });
      continue;
    }
    const m = l.match(/^(\s*)([\u25b6\u2716]) (.*?)\s*$/);
    if (!m) continue;
    if (inSummary) {
      // A tree line after a summary starts the next concatenated report.
      inSummary = false;
      ancestry = new Map();
      stack.length = 0;
    }
    const depth = Math.floor(m[1].length / 2);
    stack.length = depth;
    if (m[2] === "\u25b6") stack[depth] = m[3].replace(/ \([\d.]+m?s\)$/, "");
    else if (!ancestry.has(m[3])) ancestry.set(m[3], stack.slice(0, depth));
  }
  return [...out.values()];
}

/** Failing tests in Vitest output (` FAIL  <file> > <suite> > <test>`). */
export function parseVitestLog(log) {
  const out = new Map();
  for (const raw of log.split("\n")) {
    const m = stripAnsi(stripLogPrefix(raw)).match(/^\s*FAIL\s+(\S+\.[cm]?[jt]sx?)\s+>\s+(.+?)\s*$/);
    if (!m) continue;
    const name = `${m[1]} > ${m[2]}`;
    if (!out.has(name)) out.set(name, { name, framework: "vitest", file: m[1] });
  }
  return [...out.values()];
}

const NEXTEST_START = /^\s*(?:FAIL|TIMEOUT|SIG[A-Z]+|ABORT|LEAK-FAIL)\s+\[/;
const NEXTEST_END = (l) => /^\s*(?:PASS|FAIL|SKIP|SIG[A-Z]+|TIMEOUT|ABORT|LEAK|START|SLOW|Cancelling|Summary)\b/.test(l) || /^\s*\u2500+\s*$/.test(l);

// GitHub `--log` job/step column (`<job>\t<step>\t...`): a block never spans two.
const logSection = (raw) => {
  const tabbed = raw.split("\t");
  return tabbed.length >= 3 ? tabbed.slice(0, 2).join("\t") : "";
};

/**
 * Per line of a log, whether it lies inside a nextest diagnostic block (a
 * failing test's echoed output, the start line excluded). nextest's final
 * `Summary [...]` repeats each `FAIL [...]` line with no output after it:
 * those summary entries are not block starts, so a summary followed by
 * another job's output cannot swallow it. A block also ends at a change of
 * job/step section.
 */
export function nextestBlockMask(log) {
  const lines = log.split("\n");
  const mask = new Array(lines.length).fill(false);
  let inBlock = false;
  let inSummary = false;
  let section = null;
  for (let i = 0; i < lines.length; i++) {
    const raw = lines[i];
    const l = stripAnsi(stripLogPrefix(raw));
    const sec = logSection(raw);
    if (sec !== section) {
      inBlock = false;
      inSummary = false;
      section = sec;
    }
    if (/^\s*Summary\s+\[/.test(l)) {
      inBlock = false;
      inSummary = true;
      continue;
    }
    if (inSummary) {
      if (NEXTEST_END(l) && !/^\s*\u2500+\s*$/.test(l)) continue;
      inSummary = false;
    }
    if (NEXTEST_START.test(l)) {
      inBlock = true;
      continue;
    }
    if (inBlock && NEXTEST_END(l)) inBlock = false;
    mask[i] = inBlock;
  }
  return mask;
}

/** The log with every nextest failure block (its echoed test output) removed. */
export function withoutNextestBlocks(log) {
  const mask = nextestBlockMask(log);
  return log
    .split("\n")
    .filter((_, i) => !mask[i])
    .join("\n");
}

/** Every failing test found in a log (nextest, cargo test, node:test TAP/spec, Vitest). */
export function parseLog(log, opts) {
  const nextest = parseNextestLog(log);
  // nextest echoes each failing test's libtest output (`test x ... FAILED`):
  // that is the same failure, not a second test (#2680 filed both).
  // Drop only the echoes inside nextest's own failure blocks: a same-named
  // cargo-test failure elsewhere (another job's plain `cargo test`) is a
  // separate failure and stays visible.
  const cargo = parseCargoTestLog(withoutNextestBlocks(log));
  return [...nextest, ...cargo, ...parseNodeTapLog(log, opts), ...parseNodeSpecLog(log, opts), ...parseVitestLog(log)];
}

// ---------------------------------------------------------------------------
// Classify
// ---------------------------------------------------------------------------

// Path segments too generic to tie a test to a file.
const GENERIC = new Set(["tests", "test", "mod", "lib", "main", "src", "bin", "it", "unit", "integration", "e2e"]);

const stem = (path) => basename(path).replace(/\.(test|spec)(?=\.)/, "").replace(/\.[^.]+$/, "");

/**
 * The file stems a test is tied to: its test file and the code under test.
 * - node:test: the test file's stem with `.test` removed (`agent-workers.test.mjs`
 *   → `agent-workers`, which matches `agent-workers.mjs` too).
 * - nextest: the integration-test binary (`crate::golden_replay` → `golden_replay`)
 *   and every non-generic module segment of the test path
 *   (`engine::join_guard::tests::x` → `engine`, `join_guard`).
 */
export function subjectStems(t) {
  const stems = new Set();
  if (t.file) stems.add(stem(t.file));
  // A Java test class `FooTest` / `FooTests` / `FooIT` is tied to `Foo`.
  if (t.file?.endsWith(".java")) stems.add(stem(t.file).replace(/(Tests?|IT)$/, ""));
  if (t.framework === "nextest" || t.framework === "cargo") {
    const kind = t.binary?.split("::")[1];
    if (kind) {
      const target = kind.replace(/^(bin|test|bench|example)\//, "");
      if (kind.includes("/")) stems.add(target.replace(/-/g, "_"));
      else if (kind !== "") stems.add(kind.replace(/-/g, "_"));
    }
    const segs = (t.test ?? "").split("::");
    segs.pop(); // the test fn itself names no file
    for (const s of segs) stems.add(s);
  }
  for (const g of GENERIC) stems.delete(g);
  stems.delete("");
  return stems;
}

/**
 * Whether the crate directory `dir` (repo-relative, "" for the root) can hold
 * the crate `crate`. The package name is not on disk here, so a directory
 * matches when its name equals the crate name or is its `-`-separated suffix
 * (`engine-core` holds `nanobpmn-engine-core`; `server` holds
 * `nanobpm-gateway-rest-server`), with `-`/`_` treated alike.
 */
export function crateDirMatches(dir, crate) {
  const d = basename(dir || ".").replace(/_/g, "-");
  const c = crate.replace(/_/g, "-");
  if (d === "." || d === "") return true;
  return c === d || c.endsWith(`-${d}`);
}

// Dependency manifests and lockfiles: a change to one changes what every test
// of that package runs against (a Dependabot bump that breaks an import, #2680).
const MANIFESTS = new Set(["package.json", "package-lock.json", "npm-shrinkwrap.json", "pnpm-lock.yaml", "yarn.lock", "Cargo.toml", "Cargo.lock"]);

const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/**
 * Whether `text` names the repo path `f` as a whole path (repo-relative, or
 * under a GitHub runner checkout), not as the tail of a longer path.
 */
export function namesPath(text, f) {
  const re = new RegExp(`(?:^|[\\s'"\`(\\[=]|/home/runner/work/[^/\\s]+/[^/\\s]+/)${escapeRe(f)}(?=$|[\\s'"\`:),\\]])`, "m");
  return re.test(text);
}

/**
 * Whether `text` names the directory holding the repo path `f` as a whole
 * path, repo-relative with or without a leading `/` (Dependabot's form), or
 * under a GitHub runner checkout. A whole-tree guard can report the offending
 * directory rather than the file (the dependabot coverage guard, #3425). The
 * repository root is never matched: it would tie every failure to every change.
 * A single-component directory (`server`) is also an ordinary word, so it
 * matches only as a path: with a leading `/` or under a runner checkout, never
 * bare (`Error: server closed the connection` names no directory).
 */
export function namesDir(text, f) {
  const i = f.lastIndexOf("/");
  if (i <= 0) return false;
  const dir = f.slice(0, i);
  const lead = dir.includes("/") ? "/?" : "/";
  const re = new RegExp(`(?:^|[\\s'"\`(\\[=])${lead}${escapeRe(dir)}/?(?=$|[\\s'"\`:),\\]])|/home/runner/work/[^/\\s]+/[^/\\s]+/${escapeRe(dir)}/?(?=$|[\\s'"\`:),\\]])`, "m");
  return re.test(text);
}

/**
 * The failure output of one test in a run log: the lines after its nextest
 * `FAIL` line, or after its node:test `✖ <leaf>` line, up to the next test
 * result. A guard test that scans the whole tree (lint matrix, TLS provider
 * guard) names the offending file there, which ties it to the change (#2680).
 */
export function failureExcerpt(log, t, others = []) {
  // node:test prints only the leaf name: when another failure of this run
  // shares the leaf, a line cannot be attributed to either, so no excerpt
  // (an excerpt only adds ties; a misattributed one hides a real suspect).
  // Distinctness is keyed by reporter plus fully qualified test (#2776): within
  // one reporter any other name or file is another test; across reporters (a
  // JUnit failure and a log-only one) only an alias that can name the same
  // test may share the lines, never a different test that shares the leaf.
  if (t.framework !== "nextest" && t.framework !== "cargo") {
    const lf = String(t.name).split(" > ").pop();
    const kt = identityKeys(t);
    const distinct = (o) =>
      o.framework === t.framework ? o.name !== t.name || (o.file ?? null) !== (t.file ?? null) : o.framework !== "nextest" && o.framework !== "cargo" && !compatible(identityKeys(o), kt);
    if (others.some((o) => o !== t && String(o.name).split(" > ").pop() === lf && distinct(o))) return "";
  }
  const raw = log.split("\n");
  const lines = raw.map((l) => stripAnsi(stripLogPrefix(l)));
  // The GitHub job/step a line came from (`job\tstep\t…`): a test's output
  // never spans two sections.
  const section = raw.map((l) => {
    const p = l.split("\t");
    return p.length > 2 ? p.slice(0, 2).join("\t") : "";
  });
  // nextest's own diagnostic blocks belong to nextest failures: a cargo
  // failure of the same name in another job must never read them.
  const mask = t.framework === "nextest" || t.framework === "cargo" ? nextestBlockMask(log) : null;
  const out = [];
  const leaf = String(t.name).split(" > ").pop();
  const isStart =
    t.framework === "nextest"
      ? (l) => NEXTEST_START.test(l) && l.trimEnd().endsWith(` ${t.binary} ${t.test}`)
      : t.framework === "cargo"
        ? (l) => /^\s*(?:---- \S+ stdout ----|test \S+ \.\.\. FAILED)\s*$/.test(l) && l.includes(` ${t.test} `)
        : (l) => {
            // The whole reported name, as the reporter prints it: `guard` must
            // not own the block of `guard extra`. TAP escapes `#` and `\`.
            const m = l.match(/^\s*(?:\u2716|(not ok) \d+ -) (.*?)(?: \([\d.]+m?s\))?(?:\s+#\s+(?:SKIP|TODO).*)?\s*$/);
            return m !== null && (m[1] ? unescapeTap(m[2]) : m[2]) === leaf;
          };
  // libtest under --nocapture prints the panic inline, before the result line,
  // naming the thread by the test's full path.
  // cargo only: nextest's blocks are binary-aware, and a name-only panic
  // match would cross-attribute same-named tests of different binaries.
  const own = t.framework === "cargo" && t.test ? `thread '${t.test}'` : null;
  const isOwnPanic = (l) => own !== null && l.includes(own) && l.includes("panicked at");
  // Any libtest panic line: it starts another test's diagnostics.
  const PANIC = /^\s*thread '[^']*'(?: \(\d+\))? panicked at /;
  const isEnd =
    t.framework === "nextest"
      ? NEXTEST_END
      : t.framework === "cargo"
        ? (l) => /^\s*(?:---- \S+ stdout ----|test \S+ \.\.\. (?:ok|FAILED)|failures:|test result:)/.test(l) || (PANIC.test(l) && !isOwnPanic(l))
        : (l) => /^\s*(?:\u2714|\u2716|\u25b6|\u2139|test at |(?:not )?ok \d+ -|# Subtest:)/.test(l);
  // Lines after `i` that still belong to the same test: same section, not
  // inside a nextest block, up to the next result or another panic.
  const tail = (i) => {
    for (let j = i + 1; j < lines.length && section[j] === section[i] && !isEnd(lines[j]) && !(mask && mask[j]); j++) out.push(lines[j]);
  };
  for (let i = 0; i < lines.length; i++) {
    if (t.framework === "cargo" && mask[i]) continue;
    if (isOwnPanic(lines[i])) {
      out.push(lines[i]);
      tail(i);
      continue;
    }
    if (!isStart(lines[i])) continue;
    if (t.framework === "nextest") {
      // Only a real block start owns the lines after it (not a Summary entry).
      if (!(i + 1 < lines.length && mask[i + 1])) continue;
      for (let j = i + 1; j < lines.length && mask[j]; j++) out.push(lines[j]);
      continue;
    }
    tail(i);
  }
  return out.join("\n");
}

/**
 * Repo paths a test's source mentions (string literals and doc text with a `/`).
 * `../` prefixes (paths relative to the crate) are dropped.
 */
export function referencedPaths(source) {
  const out = new Set();
  for (const m of String(source).matchAll(/[\w.-]+(?:\/[\w.-]+)+/g)) {
    const p = m[0].replace(/^(?:\.\.?\/)+/, "").replace(/[.]+$/, "");
    if (p.includes("/") && !/^(?:https?|node):?/.test(p)) out.add(p);
  }
  return [...out];
}

const dirOf = (f) => (f.includes("/") ? f.slice(0, f.lastIndexOf("/")) : "");

/**
 * The repo path of a test's source, when it can be found: the test file, or a
 * nextest integration-test binary's `<crate dir>/tests/<name>.rs`. `repoFiles`
 * is the repository's file list at the run's head.
 */
export function testSourcePath(t, repoFiles) {
  const files = repoFiles ?? [];
  if (t.file) {
    if (files.includes(t.file)) return t.file;
    return files.find((f) => f.endsWith(`/${t.file}`)) ?? null;
  }
  const kind = t.binary?.split("::")[1];
  if (!kind || kind.includes("/")) return null;
  const crate = t.binary.split("::")[0];
  return files.find((f) => f.endsWith(`/tests/${kind}.rs`) && crateDirMatches(f.slice(0, -`/tests/${kind}.rs`.length), crate)) ?? null;
}

/**
 * A test's identity with what its failure output adds: a plain `cargo test`
 * failure panicking inside `tests/<x>.rs`, or a module below `tests/`, is that
 * integration test (a `tests/` directory in `src/` holds unit tests). The ONE
 * inference shared by classify and the source lookup (testSourcePath).
 */
export function inferredIdentity(t, excerpt) {
  const panic = t.framework === "cargo" && !t.binary && !t.file ? (excerpt ?? "").match(/panicked at (?!(?:\S+\/)?src\/)(?:\S+\/)?(tests\/(?:[\w-]+\/)*[\w-]+\.rs):\d+/) : null;
  return panic ? { ...t, file: panic[1], integration: true } : t;
}

/**
 * Decide whether a failure is a suspected intermittent failure.
 * `changedFiles` are the paths changed by the run's change (the whole PR diff,
 * else the head commit). `ctx` carries optional evidence beyond the names:
 * - `workflowPath`: the workflow file of the failing run;
 * - `workflowSource`: that workflow's text (ties only the composite actions it uses);
 * - `excerpt`: the test's failure output (see failureExcerpt);
 * - `repoFiles`: the repository's file list at the run's head;
 * - `source`: the test's source text (see testSourcePath).
 * Returns { intermittent, reason }.
 */
export function classify(t, changedFiles, ctx = {}) {
  if (!Array.isArray(changedFiles)) throw new Error("classify: the change's changed files are unknown; refusing to classify without evidence");
  // Plain `cargo test` output names no target. A panic inside `tests/<x>.rs`
  // shows an integration test, which no crate root holds: without this, a
  // PR-scoped harness (upgrade_e2e runs only on PRs touching main.rs) could
  // never surface a real intermittent failure once the whole PR diff is used.
  // Inferred before both classifiers, so the manifest tie sees the file too.
  const u = inferredIdentity(canonicalTest(t), ctx.excerpt);
  // Fail closed: a path that is still absolute cannot be compared with the
  // repo-relative diff, so no tie could ever be found.
  if (isAbsolutePath(u.file) || String(u.name).split(" > ").some(isAbsolutePath))
    return { intermittent: false, reason: `ambiguous identity: ${u.file ?? u.name} is an absolute path outside the checkout` };
  const tied = classifyByContext(u, changedFiles, ctx);
  if (tied) return { intermittent: false, reason: tied };
  return classifyByName(u, changedFiles);
}

/**
 * The ties that need more than the test's name (#2680): each is a class of
 * real red the name-only rules filed as intermittent.
 */
/**
 * Whether a changed composite-action file belongs to an action the workflow
 * uses. An unknown workflow text ties every action (no evidence of disuse).
 */
export function actionUsedBy(f, workflowSource) {
  const m = f.match(/^\.github\/actions\/([^/]+)\//);
  if (!m) return false;
  if (typeof workflowSource !== "string") return true;
  return new RegExp(`\\.github/actions/${escapeRe(m[1])}(?=$|[\\s'"/@])`, "m").test(workflowSource);
}

/**
 * The workflow text plus the text of every composite action it reaches,
 * directly or through other actions (`site-build` -> `engine-wasm-pkg` ->
 * `build-tools`). `readAction(name)` returns an action's `action.yml` text or
 * null. An unreadable action makes the closure unknown, so this returns
 * undefined and every action ties (fail closed).
 */
export function harnessSource(workflowText, readAction) {
  if (typeof workflowText !== "string") return undefined;
  const re = /\.github\/actions\/([\w.-]+)/g;
  const seen = new Set();
  const queue = [...workflowText.matchAll(re)].map((m) => m[1]);
  let text = workflowText;
  while (queue.length > 0) {
    const name = queue.shift();
    if (seen.has(name)) continue;
    seen.add(name);
    const src = readAction(name);
    if (typeof src !== "string") return undefined;
    text += `\n${src}`;
    for (const m of src.matchAll(re)) if (!seen.has(m[1])) queue.push(m[1]);
  }
  return text;
}

/**
 * The directories of the app a browser e2e test drives (#2893): its own
 * package (nearest ancestor of the spec with a `package.json` in `repoFiles`)
 * plus every local `file:` dependency that package bundles. A Playwright spec
 * renders the whole app, so a change anywhere in it can break the spec: PR
 * https://github.com/nanobpm/nano-bpm/pull/2887 changed `process-explorer/src`
 * (bundled by `console` as `file:../process-explorer`), crashed every instance
 * view, and the call-activity-nav specs were filed as intermittent.
 * Playwright provenance is inferred from the package, not the report: the
 * junit reporter output is indistinguishable from other JS junit reports, so
 * the package must carry a `playwright.config.*` and the spec must lie under
 * its `testDir` (so a node:test/vitest file in the same package is not tied).
 * The repository root is a
 * valid package (returned as ""). `readFile(path)` returns a file's text or
 * null. Returns [] when unknown or not a Playwright package.
 */
const PLAYWRIGHT_CONFIG_RE = /^playwright(\.[\w-]+)?\.config\.(ts|js|mjs|cjs|mts|cts)$/;
/** A Playwright config file name: `playwright.config.<ext>` or `playwright.<name>.config.<ext>`. */
export const isPlaywrightConfigName = (name) => PLAYWRIGHT_CONFIG_RE.test(name);
/** `rel` resolved against repo dir `d`; null when it escapes the repository. */
function resolveRel(d, rel) {
  const parts = d === "" ? [] : d.split("/");
  for (const seg of rel.split("/")) {
    if (seg === "" || seg === ".") continue;
    if (seg === "..") {
      if (parts.length === 0) return null;
      parts.pop();
    } else parts.push(seg);
  }
  return parts.join("/");
}
const inDir = (d, name) => (d === "" ? name : `${d}/${name}`);
let tsModule;
/** The error raised when scripts/ dependencies are not installed (#3248). */
export const MISSING_SCRIPTS_DEPS = "scripts/ dependencies are missing: run `cd scripts && npm ci`";
/** An environment fault (scripts/ deps not installed): never folded into a verdict by `failSafe`. */
export class MissingScriptsDepsError extends Error {}
let tsSpecifier = "@typescript/typescript6";
/** Test seam: override the parser module specifier (pass null to restore). */
export function __setTypescriptModuleForTest(specifier) {
  tsSpecifier = specifier ?? "@typescript/typescript6";
  tsModule = undefined;
}
/**
 * The TypeScript 6 compiler API (`@typescript/typescript6`, pinned in
 * scripts/package.json; TypeScript 7 ships no JS API). A missing install is an
 * environment fault, not an uncertain classification: it throws one clear
 * error instead of falling back to "uncertain" (#3248).
 */
function typescript() {
  if (tsModule === undefined) {
    try {
      tsModule = createRequire(import.meta.url)(tsSpecifier);
    } catch (e) {
      if (e?.code === "MODULE_NOT_FOUND") throw new MissingScriptsDepsError(`${MISSING_SCRIPTS_DEPS} (cannot load ${tsSpecifier})`, { cause: e });
      throw e;
    }
  }
  return tsModule;
}

/**
 * True when a module may expose the shared `devices` registry: the trusted
 * modules plus `playwright` / `playwright-core` (where the registry lives) and
 * any of their subpaths (#3076).
 */
export function aliasesDeviceRegistry(spec) {
  return PLAYWRIGHT_MODULES.has(spec) || /^(?:@playwright\/test|playwright|playwright-core)(?:\/.*)?$/.test(spec);
}

/**
 * True when the file holds a handle on the device registry other than a
 * trusted named import from an exact Playwright module (#3076).
 */
function playwrightModuleHandle(ts, sf) {
  let found = false;
  const isPw = (a) => !a || !ts.isStringLiteralLike(a) || aliasesDeviceRegistry(a.text);
  const visit = (n) => {
    if (found) return;
    if (ts.isImportDeclaration(n) && ts.isStringLiteral(n.moduleSpecifier) && aliasesDeviceRegistry(n.moduleSpecifier.text)) {
      const c = n.importClause;
      const trustedModule = PLAYWRIGHT_MODULES.has(n.moduleSpecifier.text);
      const defaultBinding = (b) => !b.isTypeOnly && (b.propertyName ?? b.name).text === "default";
      const nb = c?.namedBindings;
      if (c && !c.isTypeOnly && (c.name || (nb && (ts.isNamespaceImport(nb) || !trustedModule || nb.elements.some(defaultBinding))))) found = true;
    } else if (ts.isImportEqualsDeclaration(n) && !n.isTypeOnly) {
      const r = n.moduleReference;
      if (ts.isExternalModuleReference(r) && isPw(r.expression)) found = true;
    } else if (ts.isCallExpression(n) && n.expression.kind === ts.SyntaxKind.ImportKeyword && isPw(n.arguments[0])) {
      found = true;
    } else if (ts.isIdentifier(n) && LOADER_NAMES.has(n.text)) {
      // Any mention of a CommonJS loader (a direct, wrapped, aliased or
      // `createRequire`-made call, or `module.require`) can reach the registry
      // through a computed specifier: fail closed instead of tracking it.
      found = true;
    } else if ((ts.isImportSpecifier(n) || ts.isExportSpecifier(n)) && [n.propertyName, n.name].some((x) => x && ts.isStringLiteralLike(x) && LOADER_NAMES.has(x.text))) {
      // A string-named binding (`import { "createRequire" as mk } from
      // "node:module"`) names a loader without an identifier: the local alias
      // `mk` is the same handle, so fail closed (#3413).
      found = true;
    } else if (ts.isElementAccessExpression(n) && loaderKey(ts, n.argumentExpression)) {
      // A string-keyed loader access (`module["require"](…)`) is the same
      // handle, and so is any computed key we cannot read statically
      // (`module[k](…)`): fail closed. A plain string value elsewhere (a
      // project named "require") is data, not a loader access.
      found = true;
    }
    ts.forEachChild(n, visit);
  };
  visit(sf);
  return found;
}

/** True when an element-access key may name a loader: a loader-named string, or any non-literal key. */
function loaderKey(ts, k) {
  if (ts.isStringLiteralLike(k)) return LOADER_NAMES.has(k.text);
  return !ts.isNumericLiteral(k);
}

/** Identifiers that name a CommonJS module loader. */
const LOADER_NAMES = new Set(["require", "createRequire", "_load", "mainModule"]);

/** The exact module specifiers whose `defineConfig` / `devices` we trust (no suffix match: `./playwright/test` is a local helper). */
const PLAYWRIGHT_MODULES = new Set(["@playwright/test", "playwright/test"]);

/**
 * Every `testDir` a Playwright config can select specs from (paths relative to
 * the config's directory), or null when that cannot be determined with
 * certainty. The config is parsed with the TypeScript compiler API, never
 * scanned as text: a regex literal, string or comment that merely mentions
 * `testDir` is not the setting.
 *
 * The reader is an allow-list, not a deny-list: it resolves only a small,
 * fully understood subset (object/array literals, string literals, `const`
 * bindings, spreads of those, the real Playwright `defineConfig`, `devices[…]`
 * spreads, and a side-effect-free `.filter(arrow)` over a projects array whose
 * members all share one directory set). Anything else that can affect the
 * effective `testDir`/`projects` — an import, a call, a computed key, a getter,
 * a `let`/`var`, an alias, any reference to a followed object outside a
 * read-only position (mutation, helper call), a second or nested write to
 * `module.exports`, a cyclic spread — yields null, so the caller fails safe
 * and never suppresses a failure (#2888, #2889).
 */
export function playwrightTestDirs(text) {
  if (typeof text !== "string") return null;
  const ts = typescript();
  const sf = ts.createSourceFile("playwright.config.ts", text, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  if ((sf.parseDiagnostics ?? []).length > 0) return null;
  class Unknown extends Error {}
  const fail = () => {
    throw new Unknown();
  };
  try {
    return evaluate();
  } catch (e) {
    if (e instanceof Unknown || e instanceof RangeError) return null;
    throw e;
  }
  function evaluate() {
    const consts = new Map(); // top-level `const x = …` → initializer
    const trusted = new Map(); // local name → "defineConfig" | "devices" (from an exact Playwright module)
    let exported;
    let exportCount = 0;
    for (const st of sf.statements) {
      if (ts.isImportDeclaration(st)) {
        const from = ts.isStringLiteral(st.moduleSpecifier) ? st.moduleSpecifier.text : "";
        const nb = st.importClause?.namedBindings;
        if (PLAYWRIGHT_MODULES.has(from) && nb && ts.isNamedImports(nb) && !st.importClause.isTypeOnly)
          for (const e of nb.elements) {
            const orig = (e.propertyName ?? e.name).text;
            if (!e.isTypeOnly && (orig === "defineConfig" || orig === "devices")) trusted.set(e.name.text, orig);
          }
      } else if (ts.isVariableStatement(st)) {
        const isConst = (st.declarationList.flags & ts.NodeFlags.Const) !== 0;
        for (const d of st.declarationList.declarations)
          if (isConst && ts.isIdentifier(d.name) && d.initializer) consts.set(d.name.text, d.initializer);
      } else if (ts.isExportAssignment(st)) {
        if (st.isExportEquals) fail();
        exported = st.expression;
        exportCount++;
      } else if (ts.isExportDeclaration(st)) {
        if (!st.isTypeOnly) fail(); // `export { x as default }` / re-exports
      } else if (ts.isExpressionStatement(st) && ts.isBinaryExpression(st.expression) && st.expression.operatorToken.kind === ts.SyntaxKind.EqualsToken && isModuleExports(st.expression.left)) {
        exported = st.expression.right;
        exportCount++;
      }
    }
    if (exportCount !== 1) fail();
    // Every reference to `module`/`exports` must be that single top-level write:
    // a nested or conditional `module.exports = …`, `exports.x = …` or
    // `Object.assign(module.exports, …)` makes the export unknown.
    const refsOf = new Map(); // name → identifier reference nodes (anywhere in the file)
    const collect = (n) => {
      if (ts.isIdentifier(n) && isReference(n)) {
        if (!refsOf.has(n.text)) refsOf.set(n.text, []);
        refsOf.get(n.text).push(n);
      }
      ts.forEachChild(n, collect);
    };
    collect(sf);
    const moduleRefs = [...(refsOf.get("module") ?? []), ...(refsOf.get("exports") ?? [])];
    const topWrite = sf.statements.some((st) => ts.isExpressionStatement(st) && ts.isBinaryExpression(st.expression) && isModuleExports(st.expression.left));
    if (moduleRefs.length > (topWrite ? 1 : 0)) fail();
    // Dynamic code (`eval("c.testDir = …")`, `new Function(…)`) can mutate a
    // followed binding without any identifier reference to it: unknown.
    // The same holds when it is reached through a property or computed access
    // (`globalThis.eval`, `globalThis["ev" + "al"]`): fail on any mention of
    // `eval`/`Function` as an identifier or property name, and on any
    // reference to a global object at all.
    if (["eval", "Function", "globalThis", "global", "window", "self"].some((g) => refsOf.has(g))) fail();
    const dynamicName = (n) => {
      if ((ts.isIdentifier(n) || ts.isPrivateIdentifier(n) || ts.isStringLiteralLike(n)) && (n.text === "eval" || n.text === "Function")) fail();
      ts.forEachChild(n, dynamicName);
    };
    dynamicName(sf);

    const unwrap = (e) => {
      while (e && (ts.isParenthesizedExpression(e) || ts.isAsExpression(e) || ts.isSatisfiesExpression(e) || ts.isTypeAssertionExpression(e) || ts.isNonNullExpression(e))) e = e.expression;
      return e;
    };
    // A followed object/array binding is trusted only when every reference to
    // it, anywhere in the file, is a read-only position (spread, property
    // value, array element, the export itself). Anything else — a call
    // argument (mutating helper), member access (`c.x = …`), alias
    // (`const a = c`), delete — may change it.
    const readOnlyRef = (ref) => {
      let cur = ref;
      while (cur.parent && (ts.isParenthesizedExpression(cur.parent) || ts.isAsExpression(cur.parent) || ts.isSatisfiesExpression(cur.parent) || ts.isNonNullExpression(cur.parent))) cur = cur.parent;
      const q = cur.parent;
      if (!q) return false;
      // A position inside a containing literal/call is read-only only when that
      // container is itself on the followed path (visited while evaluating the
      // export); otherwise the binding escapes into an unchecked container
      // (`const box = [c]; box[0].testDir = …`, `mutate({ c })`) — fail.
      const onPath = (container) => visited.has(container);
      if (ts.isExportAssignment(q)) return true;
      if (ts.isSpreadAssignment(q) || ts.isSpreadElement(q)) return onPath(q.parent);
      if (ts.isArrayLiteralExpression(q)) return onPath(q);
      if (ts.isPropertyAssignment(q) && q.initializer === cur) return onPath(q.parent);
      if (ts.isShorthandPropertyAssignment(q)) return onPath(q.parent);
      // `x.filter(pureArrow)` reads x and returns a new array.
      if (ts.isPropertyAccessExpression(q) && q.expression === cur && q.name.text === "filter" && ts.isCallExpression(q.parent) && q.parent.expression === q && q.parent.arguments.length === 1 && pureArrow(q.parent.arguments[0])) return onPath(q.parent);
      if (ts.isBinaryExpression(q) && q.right === cur && isModuleExports(q.left) && ts.isExpressionStatement(q.parent) && q.parent.parent === sf) return true;
      if (ts.isCallExpression(q) && q.arguments.length === 1 && q.arguments[0] === cur && ts.isIdentifier(q.expression) && trusted.get(q.expression.text) === "defineConfig") return onPath(q);
      return false;
    };
    const constRef = (name) => {
      if (!consts.has(name) || trusted.has(name)) fail();
      // Shadowing or redeclaration anywhere makes the binding ambiguous.
      if (declCount(name) !== 1) fail();
      return consts.get(name);
    };
    const followObject = (name) => {
      const init = constRef(name);
      followed.add(name); // refs are checked once evaluation has marked the followed path
      return init;
    };
    const followed = new Set(); // const bindings the evaluation followed
    const visited = new Set(); // literal/call nodes the evaluation read (the followed path)
    const active = new Set(); // nodes being expanded: a cycle is unknown, never a RangeError
    const enter = (node, f) => {
      if (active.has(node)) fail();
      active.add(node);
      try {
        return f();
      } finally {
        active.delete(node);
      }
    };
    const str = (e) => {
      e = unwrap(e);
      if (e && (ts.isStringLiteral(e) || ts.isNoSubstitutionTemplateLiteral(e))) return e.text;
      if (e && ts.isIdentifier(e)) return enter(e, () => str(constRef(e.text))); // strings are immutable; `const` cannot be reassigned
      return fail();
    };
    const isDevicesEntry = (e) => {
      e = unwrap(e);
      return ts.isElementAccessExpression(e) && ts.isIdentifier(e.expression) && trusted.get(e.expression.text) === "devices" && declCount(e.expression.text) === 1;
    };
    // An expression → the object literal it denotes.
    const toObject = (e) => {
      e = unwrap(e);
      if (!e) fail();
      if (ts.isObjectLiteralExpression(e)) return e;
      if (ts.isIdentifier(e)) return enter(e, () => toObject(followObject(e.text)));
      if (ts.isCallExpression(e) && ts.isIdentifier(e.expression) && trusted.get(e.expression.text) === "defineConfig" && e.arguments.length === 1) {
        visited.add(e);
        return toObject(e.arguments[0]);
      }
      return fail();
    };
    const propName = (p) => {
      const n = p.name;
      if (ts.isIdentifier(n) || ts.isStringLiteral(n) || ts.isNoSubstitutionTemplateLiteral(n) || ts.isNumericLiteral(n)) return n.text;
      if (ts.isComputedPropertyName(n)) {
        const x = unwrap(n.expression);
        if (ts.isStringLiteral(x) || ts.isNoSubstitutionTemplateLiteral(x)) return x.text;
      }
      return fail(); // unresolved key: it may be `testDir` or `projects`
    };
    // The effective own properties of an object literal, in property order (a
    // later property or spread overrides an earlier one): name → value node.
    // Memoized per literal node: a binding spread repeatedly (`{ ...c, ...c }`
    // nested N deep) is expanded once, not 2^N times. Cycle detection stays in
    // `enter`, which runs before a result is cached.
    const effectiveMemo = new Map();
    const withDevice = new Set(); // effective maps that spread a device descriptor: an absent key is not provably absent
    const effective = (obj) => {
      if (effectiveMemo.has(obj)) return effectiveMemo.get(obj);
      const r = effectiveUncached(obj);
      effectiveMemo.set(obj, r);
      return r;
    };
    // A device descriptor may overwrite any earlier key except testDir/projects
    // (which it never carries): an earlier literal value is no longer known, so
    // drop it and let the opacity flag make it UNKNOWN (#3076).
    const forgetDeviceOverwritable = (out) => {
      for (const k of [...out.keys()]) if (k !== "testDir" && k !== "projects") out.delete(k);
    };
    const effectiveUncached = (obj) =>
      enter(obj, () => {
        visited.add(obj);
        const out = new Map();
        for (const p of obj.properties) {
          if (ts.isSpreadAssignment(p)) {
            if (isDevicesEntry(p.expression)) {
              withDevice.add(out); // device descriptors carry no testDir/projects (refs checked unmutated below)
              forgetDeviceOverwritable(out);
              continue;
            }
            const inner = effective(toObject(p.expression));
            if (withDevice.has(inner)) {
              withDevice.add(out); // opacity survives nested/indirect spreads
              forgetDeviceOverwritable(out); // the nested descriptor may overwrite earlier keys too
            }
            for (const [k, v] of inner) out.set(k, v);
            continue;
          }
          const name = propName(p);
          // `__proto__: x` sets the prototype: inherited getters/keys (`testDir`,
          // `projects`, …) are invisible to an own-property reading (#3076).
          if (name === "__proto__") fail();
          if (ts.isPropertyAssignment(p)) out.set(name, p.initializer);
          else if (ts.isShorthandPropertyAssignment(p)) out.set(name, p.name);
          else if (ts.isGetAccessorDeclaration(p) || ts.isSetAccessorDeclaration(p)) fail(); // any accessor runs code on spread/read (`this.testDir = …`)
          else if (name === "testDir" || name === "projects") fail(); // method
          else out.set(name, null);
        }
        return out;
      });
    // An expression → the array of element expressions it denotes.
    const elementsMemo = new Map();
    const toElements = (e) => {
      e = unwrap(e);
      if (ts.isArrayLiteralExpression(e) && elementsMemo.has(e)) return elementsMemo.get(e);
      if (ts.isArrayLiteralExpression(e))
        return enter(e, () => {
          visited.add(e);
          const out = [];
          for (const el of e.elements) {
            if (ts.isSpreadElement(el)) out.push(...toElements(el.expression));
            else out.push(el);
            if (out.length > 10000) fail(); // `[...a, ...a]` nested: a genuinely exponential list is unknown, not a stall
          }
          elementsMemo.set(e, out);
          return out;
        });
      if (ts.isIdentifier(e)) return enter(e, () => toElements(followObject(e.text)));
      return fail();
    };
    // Every reference to a followed binding, anywhere in the file, must be a
    // read-only position on the followed path.
    const checkFollowed = () => {
      for (const name of followed) for (const r of refsOf.get(name) ?? []) if (!readOnlyRef(r)) fail();
      // A device descriptor is trusted to carry no testDir/projects only while
      // nothing can mutate it: every reference to a trusted `devices` must be
      // `devices[…]` spread directly into an object literal (#3076).
      // Any other handle on a Playwright module (namespace/default import,
      // `import x = require(…)`, `require(…)`, `import(…)`) reaches the same
      // `devices` object unchecked, so it voids that trust (#3076).
      if ([...trusted.values()].includes("devices") && playwrightModuleHandle(ts, sf)) fail();
      for (const [local, orig] of trusted) {
        if (orig !== "devices") continue;
        for (const r of refsOf.get(local) ?? []) {
          const q = r.parent;
          if (!q || !ts.isElementAccessExpression(q) || q.expression !== r) fail();
          let cur = q;
          while (cur.parent && (ts.isParenthesizedExpression(cur.parent) || ts.isAsExpression(cur.parent) || ts.isSatisfiesExpression(cur.parent) || ts.isNonNullExpression(cur.parent))) cur = cur.parent;
          if (!cur.parent || !ts.isSpreadAssignment(cur.parent)) fail();
        }
      }
    };
    const top = effective(toObject(exported));
    const topDir = top.has("testDir") ? str(top.get("testDir")) : ".";
    if (!top.has("projects")) {
      checkFollowed();
      return [topDir];
    }
    // projects: each project's own effective testDir, inheriting the top-level
    // one only when it sets none (the top-level dir is a default, not a project).
    const projectDirs = (elements) => {
      const dirs = new Set();
      for (const el of elements) {
        const p = effective(toObject(el));
        dirs.add(p.has("testDir") ? str(p.get("testDir")) : topDir);
      }
      return dirs;
    };
    let pv = unwrap(top.get("projects"));
    let predicate = null;
    if (pv && ts.isCallExpression(pv) && ts.isPropertyAccessExpression(pv.expression) && pv.expression.name.text === "filter" && pv.arguments.length === 1 && pureArrow(pv.arguments[0])) {
      visited.add(pv);
      predicate = pv.arguments[0];
      pv = pv.expression.expression;
    }
    const elements = toElements(pv);
    // An empty project list selects no spec at all; reading it as a known
    // non-match could tie an unrelated failure to the change (#3076).
    if (elements.length === 0) fail();
    const dirs = projectDirs(elements);
    if (predicate) {
      // A filter keeps an unknown subset — possibly none, in which case no
      // project selects any spec and the unfiltered dirs would tie an
      // unrelated failure to the change. So it is resolved only when every
      // project agrees on one dir AND at least one project provably survives
      // the predicate; otherwise unresolved (fail safe; review of
      // https://github.com/nanobpm/nano-bpm/pull/3062).
      if (dirs.size !== 1) fail();
      let survivor = false;
      for (const el of elements) {
        const p = effective(toObject(el));
        if (predicateTruth(predicate, p, str, withDevice.has(p)) === true) survivor = true;
      }
      if (!survivor) fail();
    }
    checkFollowed();
    return [...dirs];
  }
  function isModuleExports(e) {
    return ts.isPropertyAccessExpression(e) && ts.isIdentifier(e.expression) && e.expression.text === "module" && e.name.text === "exports";
  }
  function isReference(n) {
    const p = n.parent;
    if (!p) return false;
    if ((ts.isPropertyAccessExpression(p) || ts.isQualifiedName(p)) && p.name === n) return false;
    if ((ts.isPropertyAssignment(p) || ts.isMethodDeclaration(p) || ts.isPropertyDeclaration(p) || ts.isGetAccessorDeclaration(p) || ts.isSetAccessorDeclaration(p) || ts.isPropertySignature(p)) && p.name === n) return false;
    if ((ts.isVariableDeclaration(p) || ts.isFunctionDeclaration(p) || ts.isParameter(p) || ts.isBindingElement(p) || ts.isClassDeclaration(p) || ts.isImportSpecifier(p) || ts.isImportClause(p) || ts.isNamespaceImport(p) || ts.isTypeAliasDeclaration(p) || ts.isInterfaceDeclaration(p)) && (p.name === n || p.propertyName === n)) return false;
    if (ts.isTypeReferenceNode(p)) return false;
    return true;
  }
  function declCount(name) {
    let c = 0;
    const walk = (n) => {
      if ((ts.isVariableDeclaration(n) || ts.isFunctionDeclaration(n) || ts.isParameter(n) || ts.isBindingElement(n) || ts.isClassDeclaration(n) || ts.isImportSpecifier(n) || ts.isImportClause(n) || ts.isNamespaceImport(n) || ts.isImportEqualsDeclaration(n)) && n.name && ts.isIdentifier(n.name) && n.name.text === name) c++;
      ts.forEachChild(n, walk);
    };
    walk(sf);
    return c;
  }
  /**
   * Three-valued truth of a pure filter predicate for one project (its
   * effective literal properties): true / false when provable, undefined when
   * not. Only literals, `param.key` reads of a literal string property, `!`,
   * `===`/`!==`/`==`/`!=` and `&&`/`||` are understood; anything else (free
   * identifiers such as env flags, calls) is unknown.
   */
  function predicateTruth(f, project, str, opaque) {
    if (f.parameters.length !== 1 || !ts.isIdentifier(f.parameters[0].name)) return undefined;
    const param = f.parameters[0].name.text;
    let body = f.body;
    if (ts.isBlock(body)) {
      if (body.statements.length !== 1 || !ts.isReturnStatement(body.statements[0]) || !body.statements[0].expression) return undefined;
      body = body.statements[0].expression;
    }
    const UNKNOWN = Symbol("unknown");
    const val = (e) => {
      while (ts.isParenthesizedExpression(e)) e = e.expression;
      if (ts.isStringLiteral(e) || ts.isNoSubstitutionTemplateLiteral(e)) return e.text;
      if (e.kind === ts.SyntaxKind.TrueKeyword) return true;
      if (e.kind === ts.SyntaxKind.FalseKeyword) return false;
      if (ts.isPropertyAccessExpression(e) && ts.isIdentifier(e.expression) && e.expression.text === param) {
        const k = e.name.text;
        if (!project.has(k)) return opaque ? UNKNOWN : undefined; // provably absent on a literal project (not when a device descriptor may supply it)
        const v = project.get(k);
        if (v === null) return UNKNOWN;
        try {
          return str(v);
        } catch (err) {
          if (err instanceof Unknown) return UNKNOWN;
          throw err;
        }
      }
      if (ts.isPrefixUnaryExpression(e) && e.operator === ts.SyntaxKind.ExclamationToken) {
        const v = val(e.operand);
        return v === UNKNOWN ? UNKNOWN : !v;
      }
      if (ts.isBinaryExpression(e)) {
        const op = e.operatorToken.kind;
        if (op === ts.SyntaxKind.BarBarToken || op === ts.SyntaxKind.AmpersandAmpersandToken) {
          const or = op === ts.SyntaxKind.BarBarToken;
          const a = val(e.left);
          const b = val(e.right);
          const ta = a === UNKNOWN ? UNKNOWN : Boolean(a);
          const tb = b === UNKNOWN ? UNKNOWN : Boolean(b);
          if (or) return ta === true || tb === true ? true : ta === false && tb === false ? false : UNKNOWN;
          return ta === false || tb === false ? false : ta === true && tb === true ? true : UNKNOWN;
        }
        const eq = op === ts.SyntaxKind.EqualsEqualsEqualsToken || op === ts.SyntaxKind.EqualsEqualsToken;
        const ne = op === ts.SyntaxKind.ExclamationEqualsEqualsToken || op === ts.SyntaxKind.ExclamationEqualsToken;
        if (eq || ne) {
          const a = val(e.left);
          const b = val(e.right);
          if (a === UNKNOWN || b === UNKNOWN) return UNKNOWN;
          return eq ? a === b : a !== b;
        }
      }
      return UNKNOWN;
    };
    const v = val(body);
    return v === UNKNOWN ? undefined : Boolean(v);
  }
  /** An arrow/function whose body assigns, deletes, updates and calls nothing (cannot mutate a project). */
  function pureArrow(f) {
    if (!ts.isArrowFunction(f) && !ts.isFunctionExpression(f)) return false;
    let pure = true;
    const walk = (n) => {
      if (ts.isCallExpression(n) || ts.isNewExpression(n) || ts.isDeleteExpression(n) || ts.isTaggedTemplateExpression(n)) pure = false;
      else if (ts.isBinaryExpression(n) && n.operatorToken.kind >= ts.SyntaxKind.FirstAssignment && n.operatorToken.kind <= ts.SyntaxKind.LastAssignment) pure = false;
      else if ((ts.isPrefixUnaryExpression(n) || ts.isPostfixUnaryExpression(n)) && (n.operator === ts.SyntaxKind.PlusPlusToken || n.operator === ts.SyntaxKind.MinusMinusToken)) pure = false;
      if (pure) ts.forEachChild(n, walk);
    };
    ts.forEachChild(f, walk);
    return pure;
  }
}
/**
 * The Rust crate a browser e2e spec drives, or undefined (#2855, #3445).
 *
 * An e2e package declares the crates its suites drive in its own
 * `package.json` — the single source of truth, next to the suite — as
 * `"nanobpm": { "e2eCrates": { "<testDir>": "<crate>" } }`, where `<testDir>`
 * is relative to the package (`"."` for every spec in it). A spec under such a
 * testDir is attributed to the crate's whole Cargo path-dependency closure as
 * well as its package's subject dirs, so a gateway (`server/`) change that
 * breaks it is the change's own, never filed as intermittent. The deepest
 * matching testDir wins. A declaration that cannot be read with certainty (an
 * unreadable or malformed manifest, a malformed `e2eCrates`) THROWS (to
 * failSafe: a real red), never silently drops the tie.
 */
export function e2eSuiteCrate(srcPath, repoFiles, readFile) {
  if (!srcPath) return undefined;
  const files = new Set(repoFiles ?? []);
  let d = dirOf(srcPath);
  while (d !== "" && !files.has(inDir(d, "package.json"))) d = dirOf(d);
  const manifestPath = inDir(d, "package.json");
  if (!files.has(manifestPath)) return undefined;
  const text = readFile(manifestPath);
  if (typeof text !== "string") throw new Error(`cannot read ${manifestPath}: e2e crate attribution is uncertain`);
  let manifest;
  try {
    manifest = JSON.parse(text);
  } catch {
    throw new Error(`cannot parse ${manifestPath}: e2e crate attribution is uncertain`);
  }
  const decl = manifest?.nanobpm?.e2eCrates;
  if (decl === undefined) return undefined;
  if (!decl || typeof decl !== "object" || Array.isArray(decl)) throw new Error(`${manifestPath}: nanobpm.e2eCrates must be an object of testDir -> crate`);
  let best;
  for (const [rel, crate] of Object.entries(decl)) {
    if (typeof crate !== "string" || crate === "") throw new Error(`${manifestPath}: nanobpm.e2eCrates["${rel}"] must be a crate name`);
    const td = resolveRel(d, rel);
    if (td === null) throw new Error(`${manifestPath}: nanobpm.e2eCrates testDir "${rel}" leaves the repository`);
    if (!(td === "" || srcPath.startsWith(`${td}/`))) continue;
    if (!best || td.length > best.td.length) best = { td, crate };
  }
  return best?.crate;
}

export function e2eSubjectDirs(srcPath, repoFiles, readFile) {
  if (!srcPath) return [];
  const files = new Set(repoFiles ?? []);
  let d = dirOf(srcPath);
  while (d !== "" && !files.has(inDir(d, "package.json"))) d = dirOf(d);
  if (!files.has(inDir(d, "package.json"))) return [];
  // Every Playwright config in the package counts: `playwright.config.*` and
  // named variants such as `playwright.tls.config.ts` (#2855).
  const configs = [...files].filter((f) => dirOf(f) === d && isPlaywrightConfigName(f.slice(d === "" ? 0 : d.length + 1))).sort();
  if (configs.length === 0) return [];
  // Only a spec Playwright selects is a browser test: a package's node:test or
  // vitest junit failures share it but are not (review of PR 2919). The spec
  // must lie under one of the config's `testDir`s (default: the config's
  // directory). The config is read with a real parser (playwrightTestDirs);
  // when its testDirs cannot be determined with certainty (unreadable,
  // unparseable, computed, or possibly overridden by an imported spread) we
  // fail SAFE: we THROW (to failSafe: a real red). Collapsing the unknown to
  // `[]` would be a known non-match, and classify would then still call the
  // failure intermittent when the change touches nothing else — uncertainty
  // must stay a real red (never suppress a failure; #2888, #2889, #2991).
  const testDirs = [];
  for (const config of configs) {
    const t = playwrightTestDirs(readFile(config));
    if (t === null) throw new Error(`cannot determine the Playwright testDirs of ${config}: classification is uncertain`);
    testDirs.push(...t);
  }
  const under = testDirs.some((rel) => {
    const td = resolveRel(d, rel);
    return td !== null && (td === "" || srcPath.startsWith(`${td}/`));
  });
  if (!under) return [];
  const dirs = [d];
  // A failed lookup THROWS out (to failSafe: a real red); only a missing or
  // malformed manifest degrades to the spec's own package (#2744).
  const manifestText = readFile(inDir(d, "package.json"));
  let manifest = null;
  try {
    manifest = JSON.parse(manifestText ?? "null");
  } catch {
    manifest = null;
  }
  for (const key of ["dependencies", "devDependencies", "peerDependencies", "optionalDependencies"]) {
    const deps = manifest?.[key];
    if (!deps || typeof deps !== "object") continue;
    for (const spec of Object.values(deps)) {
      if (typeof spec !== "string" || !spec.startsWith("file:")) continue;
      const r = resolveRel(d, spec.slice(5));
      if (r) dirs.push(r);
    }
  }
  return dirs;
}

/**
 * The directories of every crate a Rust test's crate builds against (#2816):
 * the crate's own directory plus the transitive closure of its Cargo `path`
 * dependencies. An engine-core change broke a nano-server-storage unit test
 * (it depends on engine-core by `path`), and the watcher filed it as
 * intermittent because the test's own crate was untouched. `readFile(path)`
 * returns a file's text or null. Returns undefined when no crate directory
 * matches (no dependency tie is made); THROWS when any manifest it must read
 * is unreadable or not valid TOML (#2991): the closure is then unknown, which
 * `failSafe` turns into a real red.
 */
export function rustPathDepDirs(crate, repoFiles, readFile) {
  const manifests = new Set((repoFiles ?? []).filter((f) => f === "Cargo.toml" || f.endsWith("/Cargo.toml")));
  // The repository root ("") is a valid package directory: keep it for the
  // `[package] name` lookup, but not for the directory-name fallback, which
  // would match every crate at the root (review of PR 2934).
  const dirs = [...manifests].map(dirOf);
  // Prefer the manifest's declared `[package] name` (`nanobpmn-search` lives in
  // `nano-search`); fall back to the directory-name heuristic.
  const norm = (n) => n.replace(/_/g, "-");
  // Parse each manifest once into its dependency tables, so a workspace
  // root's own `[dependencies]` never leak into a member's closure (review of
  // PR 2934): only `[dependencies]`-family tables of crates in the closure,
  // `workspace = true` entries resolved through `[workspace.dependencies]`, and
  // `[patch.*]` entries for packages a closure crate actually depends on count.
  const parsed = new Map();
  const parse = (d) => {
    if (parsed.has(d)) return parsed.get(d);
    const text = readFile(inDir(d, "Cargo.toml"));
    // An unreadable or unparsable manifest makes the closure unknown: throw
    // (to failSafe: a real red), never shrink the closure to what was read (#2991).
    if (typeof text !== "string") throw new Error(`cannot read ${inDir(d, "Cargo.toml")}: the Cargo closure is uncertain`);
    let out;
    try {
      out = parseCargoDeps(text);
    } catch (e) {
      if (e instanceof MissingScriptsDepsError) throw e;
      throw new Error(`cannot parse ${inDir(d, "Cargo.toml")}: the Cargo closure is uncertain (${e.message})`, { cause: e });
    }
    parsed.set(d, out);
    return out;
  };
  const byName = [];
  for (const d of dirs) {
    const name = parse(d).packageName;
    if (name !== undefined && norm(name) === norm(crate)) byName.push(d);
  }
  const roots = byName.length > 0 ? byName : dirs.filter((d) => d !== "" && crateDirMatches(d, crate));
  if (roots.length === 0) return undefined;
  const ancestors = (d) => {
    const out = [];
    if (d === "") return out;
    for (let a = dirOf(d); ; a = dirOf(a)) {
      if (manifests.has(inDir(a, "Cargo.toml"))) out.push(a);
      if (a === "") break;
    }
    return out;
  };
  // Cargo applies `[patch]` only from the build's root manifest (the test
  // crate's own, or its enclosing workspace root), never from a dependency's
  // manifest: resolve that effective patch set once per test crate and apply
  // it throughout traversal (review of PR 2934).
  const rootPatches = [];
  for (const r of roots) {
    for (const a of [r, ...ancestors(r)]) {
      const am = parse(a);
      for (const pt of am.patches) rootPatches.push({ dir: a, pt });
    }
  }
  const seen = new Set();
  const queue = [...roots];
  const push = (r) => {
    if (r !== null && manifests.has(inDir(r, "Cargo.toml")) && !seen.has(r)) queue.push(r);
  };
  while (queue.length > 0) {
    const d = queue.shift();
    if (seen.has(d)) continue;
    seen.add(d);
    const m = parse(d);
    if (m === null) return undefined;
    const anc = ancestors(d);
    const isRoot = roots.includes(d);
    for (const dep of m.deps) {
      // Cargo builds `[dev-dependencies]` only for the crate under test, never
      // for its dependencies: follow them for root crates only.
      if (dep.dev && !isRoot) continue;
      if (dep.path !== undefined) push(resolveRel(d, dep.path));
      if (dep.workspace) {
        // The nearest enclosing `[workspace.dependencies]` defining it.
        // A workspace-root package resolves through its own manifest first.
        for (const a of [d, ...anc]) {
          const am = parse(a);
          const wd = am.workspaceDeps.find((w) => w.key === dep.key);
          if (wd) {
            if (wd.path !== undefined) push(resolveRel(a, wd.path));
            dep.pkg = wd.pkg;
            break;
          }
        }
      }
      // The test build's effective root patches redirect it.
      for (const { dir, pt } of rootPatches) {
        if (norm(pt.pkg) === norm(dep.pkg) && pt.path !== undefined) push(resolveRel(dir, pt.path));
      }
    }
  }
  return seen;
}

let tomlModule;
/** smol-toml (pinned in scripts/package.json); a missing install is an environment fault (#3248). */
function toml() {
  if (tomlModule === undefined) {
    try {
      tomlModule = createRequire(import.meta.url)("smol-toml");
    } catch (e) {
      if (e?.code === "MODULE_NOT_FOUND") throw new MissingScriptsDepsError(`${MISSING_SCRIPTS_DEPS} (cannot load smol-toml)`, { cause: e });
      throw e;
    }
  }
  return tomlModule;
}

/**
 * A Cargo manifest's dependency entries (#2816), read with a real TOML parser
 * (#2991) rather than a lexical scan, so every TOML spelling of a key, string
 * or table (quoted keys, literal strings, dotted keys, inline and standard
 * tables) means what Cargo reads. Returns `{ deps, workspaceDeps, patches }`,
 * each a list of `{ key, pkg, path?, workspace, dev }` (`dev`: from a
 * `[dev-dependencies]` table), plus the `[package] name` as `packageName`. `deps` covers `[dependencies]`,
 * `[dev-dependencies]`, `[build-dependencies]` (and the legacy `dev_`/`build_`
 * spellings) and their `[target.*.…]` forms; `[lib]`/`[[bin]]` `path` keys are
 * never dependencies.
 *
 * Fail-closed: a manifest that is not valid TOML, or whose dependency entry
 * has a shape Cargo would not accept (a non-string `path`/`package`, a
 * non-table section), THROWS — the closure is then unknown, which the caller
 * turns into a real red, never a default. (`cargo metadata` is not used: the
 * watcher reads manifests at a commit through the API, with no checkout.)
 */
export function parseCargoDeps(text) {
  const doc = toml().parse(text);
  const deps = [];
  const workspaceDeps = [];
  const patches = [];
  const isTable = (v) => v !== null && typeof v === "object" && !Array.isArray(v) && !(v instanceof Date);
  const bad = (msg) => {
    throw new Error(`Cargo manifest: ${msg}`);
  };
  const table = (v, where) => {
    if (v === undefined) return {};
    if (!isTable(v)) bad(`${where} is not a table`);
    return v;
  };
  const collect = (list, tbl, where, dev) => {
    for (const [key, spec] of Object.entries(table(tbl, where))) {
      const e = { key, pkg: key, workspace: false, dev };
      if (typeof spec === "string") {
        list.push(e);
        continue;
      }
      if (!isTable(spec)) bad(`${where}.${key} is neither a version string nor a table`);
      if (spec.path !== undefined) {
        if (typeof spec.path !== "string") bad(`${where}.${key}.path is not a string`);
        e.path = spec.path;
      }
      if (spec.package !== undefined) {
        if (typeof spec.package !== "string") bad(`${where}.${key}.package is not a string`);
        e.pkg = spec.package;
      }
      if (spec.workspace !== undefined) {
        if (typeof spec.workspace !== "boolean") bad(`${where}.${key}.workspace is not a boolean`);
        e.workspace = spec.workspace;
      }
      list.push(e);
    }
  };
  const depTables = (scope, where) => {
    collect(deps, scope.dependencies, `${where}dependencies`, false);
    collect(deps, scope["build-dependencies"], `${where}build-dependencies`, false);
    collect(deps, scope.build_dependencies, `${where}build_dependencies`, false);
    collect(deps, scope["dev-dependencies"], `${where}dev-dependencies`, true);
    collect(deps, scope.dev_dependencies, `${where}dev_dependencies`, true);
  };
  depTables(doc, "");
  for (const [cfg, scope] of Object.entries(table(doc.target, "target"))) {
    if (!isTable(scope)) bad(`target.${cfg} is not a table`);
    depTables(scope, `target.${cfg}.`);
  }
  collect(workspaceDeps, table(doc.workspace, "workspace").dependencies, "workspace.dependencies", false);
  for (const [src, tbl] of Object.entries(table(doc.patch, "patch"))) collect(patches, tbl, `patch.${src}`, false);
  const pkgName = table(doc.package, "package").name;
  if (pkgName !== undefined && typeof pkgName !== "string") bad("package.name is not a string");
  return { deps, workspaceDeps, patches, packageName: pkgName };
}

function classifyByContext(t, changedFiles, { workflowPath, workflowSource, excerpt, repoFiles, source, subjectDirs, crateDirs }) {
  // A Rust test builds against its crate's whole path-dependency closure.
  if (crateDirs) {
    // A file belongs to its nearest enclosing Cargo package: a nested
    // package outside the closure is not covered by an ancestor (e.g. the
    // repository-root package) that is in it.
    const pkgDirs = new Set((repoFiles ?? []).filter((g) => basename(g) === "Cargo.toml").map((g) => dirOf(g)));
    for (const x of crateDirs) pkgDirs.add(x);
    const owner = (f) => {
      let d = dirOf(f);
      for (;;) {
        if (pkgDirs.has(d)) return d;
        if (d === "") return undefined;
        d = dirOf(d);
      }
    };
    for (const f of changedFiles) {
      const d = owner(f);
      if (d !== undefined && crateDirs.has(d)) return `change touches ${f}, in ${d || "repository root"}, a crate the test's crate builds against (Cargo path dependency)`;
    }
  }
  // A browser e2e test drives its whole app, bundled local packages included.
  // Playwright failures arrive via parseJunit as "junit"; subjectDirs is only
  // non-empty for a Playwright package, so it carries the provenance.
  if (t.framework === "playwright" || t.framework === "junit") {
    for (const f of changedFiles) {
      const d = (subjectDirs ?? []).find((x) => x === "" || f.startsWith(`${x}/`));
      if (d !== undefined) return `change touches ${f}, in the app the browser e2e test drives (${d || "repository root"})`;
    }
  }
  for (const f of changedFiles) {
    // The change edited the harness that ran the test (the run's own workflow,
    // or a composite action it uses): the failure is the change's own.
    if ((workflowPath && f === workflowPath) || actionUsedBy(f, workflowSource))
      return `change touches ${f}, the CI harness that ran the test`;
    // A whole-tree guard names the offending file in its failure output.
    if (excerpt && namesPath(excerpt, f)) return `the failure output names ${f}, which the change touches`;
    if (excerpt && namesDir(excerpt, f)) return `the failure output names the directory of ${f}, which the change touches`;
    // A dependency bump of the test's own package (or crate).
    const base = basename(f);
    if (MANIFESTS.has(base)) {
      const d = dirOf(f);
      const crate = t.binary ? t.binary.split("::")[0] : null;
      if (t.file && (d === "" || t.file.startsWith(`${d}/`) || (repoFiles ?? []).some((g) => g.startsWith(`${d}/`) && (g === `${d}/${t.file}` || g.endsWith(`/${t.file}`)))))
        return `change touches ${f}, a dependency manifest of the test's package`;
      if (crate && d !== "" && crateDirMatches(d, crate)) return `change touches ${f}, a dependency manifest of the test's crate`;
      // A workspace manifest/lockfile covers every member crate under it.
      if (crate && (repoFiles ?? []).some((g) => g.endsWith("/Cargo.toml") && (d === "" || g.startsWith(`${d}/`)) && dirOf(g) !== d && crateDirMatches(dirOf(g), crate)))
        return `change touches ${f}, a dependency manifest of the test's workspace`;
    }
  }
  // A guard over a named surface: the test's source mentions a path in the
  // same directory as a changed file (`formal/kani/check.sh` → `formal/kani/README.md`).
  if (source) {
    const refs = referencedPaths(source);
    for (const f of changedFiles) {
      for (const r of refs) {
        const rd = dirOf(r);
        if (f === r || f.endsWith(`/${r}`) || f.startsWith(`${r}/`) || (rd.includes("/") && dirOf(f) === rd))
          return `change touches ${f}, which the test's source references (${r})`;
      }
    }
  }
  return null;
}

function classifyByName(t, changedFiles) {
  const stems = subjectStems(t);
  const rust = t.framework === "nextest" || t.framework === "cargo";
  // A unit test (lib or bin target, or plain `cargo test` with no binary id)
  // may live in an inline `mod tests` of the crate root; tie it to that root OF
  // THE TEST'S OWN CRATE (nextest binary id `crate[::kind]`). Plain `cargo test`
  // output names no crate, so any crate root counts (fail toward "not intermittent").
  const crate = rust && t.binary ? t.binary.split("::")[0] : null;
  const kind = t.binary?.includes("::") ? t.binary.split("::")[1] : t.binary ? "lib" : null;
  const roots = !rust || t.integration
    ? []
    : kind === null
      ? ["src/main.rs", "src/lib.rs"]
      : kind === "lib"
        ? ["src/lib.rs"]
        : kind.startsWith("bin/")
          ? ["src/main.rs", `src/bin/${kind.slice(4)}.rs`]
          : [];
  const isRoot = (f) =>
    roots.some((r) => {
      if (f !== r && !f.endsWith(`/${r}`)) return false;
      if (crate === null) return true;
      return crateDirMatches(f.slice(0, f.length - r.length).replace(/\/$/, ""), crate);
    });
  for (const f of changedFiles) {
    if (isRoot(f)) return { intermittent: false, reason: `change touches ${f}, the crate root of an inline test module` };
    // Playwright names the spec relative to its testDir, so match a path suffix.
    if (t.file && (f === t.file || f.endsWith(`/${t.file}`))) return { intermittent: false, reason: `change touches the test file ${f}` };
    const s = stem(f).replace(/-/g, "_");
    // Stem and module-directory ties only hold inside the test's own crate.
    if (crate !== null) {
      const at = f.split("/").findIndex((seg, i, a) => i < a.length - 1 && ["src", "tests", "benches", "examples"].includes(seg));
      if (at >= 0 && !crateDirMatches(f.split("/").slice(0, at).join("/"), crate)) continue;
    }
    for (const x of stems) {
      if (s === x.replace(/-/g, "_")) return { intermittent: false, reason: `change touches ${f}, tied to the test` };
    }
    // A Rust module directory (`engine/join_guard/mod.rs` or `join_guard/foo.rs`).
    for (const dir of f.split("/").slice(0, -1)) {
      if (stems.has(dir) && !GENERIC.has(dir) && rust && (t.test ?? "").split("::").includes(dir))
        return { intermittent: false, reason: `change touches ${f}, in the test's module` };
    }
  }
  return { intermittent: true, reason: "change touches neither the test nor its subject" };
}

// ---------------------------------------------------------------------------
// Track
// ---------------------------------------------------------------------------

export const runLine = (r) => `- ${r.url} — branch \`${r.branch}\` @ \`${String(r.sha).slice(0, 12)}\` (${r.event ?? "?"}, ${r.date ?? "?"})`;

export function issueTitle(t) {
  const max = 200;
  const title = `Intermittent test: ${t.name}`;
  return title.length > max ? `${title.slice(0, max - 1)}…` : title;
}

export function issueBody(t, runs) {
  return [
    markerFor(t.name),
    `The test \`${t.name}\` failed on a run whose change touches neither the test nor the code it tests, so it is a suspected **intermittent** failure.`,
    "",
    t.file ? `Test file: \`${t.file}\`` : null,
    "",
    "AGENTS.md: there is no such thing as a flaky test, and no test retries. Root-cause it (product or test defect) and close this issue with a fix PR that carries a red/green reproduction. This issue is never closed automatically; the watcher appends every further failure below.",
    "",
    "## Failing runs",
    "",
    RUNS_BEGIN,
    ...runs.map(runLine),
    RUNS_END,
    "",
    "_Maintained by `scripts/intermittent-tests.mjs` (https://github.com/nanobpm/nano-bpm/issues/2528)._",
  ]
    .filter((l) => l !== null)
    .join("\n");
}

/** The test name an issue tracks, from its hidden marker (or null). */
export function trackedName(issue) {
  const m = String(issue.body ?? "").match(MARKER_RE);
  return m ? m[1] : null;
}

/** The test file an issue tracks, from its `Test file:` line (or null). */
export function trackedFile(issue) {
  const m = String(issue.body ?? "").match(/^Test file: `([^`\n]+)`$/m);
  return m ? m[1] : null;
}

/**
 * Whether a recurrence reopens this issue (#2537). Closed as fixed
 * (`COMPLETED`, or a legacy/unknown reason) means the fix did not hold:
 * reopen. Closed as `NOT_PLANNED` or `DUPLICATE` is a deliberate human
 * dismissal: the run is still recorded, but the issue stays closed.
 */
export function reopensOnRecurrence(issue) {
  if (String(issue.state).toUpperCase() !== "CLOSED") return false;
  const reason = String(issue.stateReason ?? "").toUpperCase();
  return reason !== "NOT_PLANNED" && reason !== "DUPLICATE";
}

/**
 * Pure upsert decision for one failure. `issues` are the existing
 * `intermittent-test` issues (any state) as { number, state, body }.
 * Returns one of:
 *   { action: "create", title, body }
 *   { action: "update", number, body }   — the run is appended, or (for a
 *     run already listed) only the Test file line is adopted
 *   { action: "noop", number, reason }   — the run is already listed
 * A closed issue for the same test is reopened (`reopen: true`) only when it
 * was closed as fixed (see reopensOnRecurrence) and a
 * new run is appended: the fix did not hold. Adopting the file alone does
 * not reopen.
 */
export function planUpsert(issues, t, run) {
  // Identity is name + file: two same-named tests in different files are
  // distinct failures and get distinct issues (#2680). Existing issues carry
  // the file in their `Test file:` line, so no marker migration is needed.
  // A recurrence whose reporter gave no file (log-only) is the same test as a
  // unique same-named issue; a filed recurrence also matches a unique
  // same-named file-less (legacy/log-only) issue. Ambiguity creates fresh.
  const file = t.file ?? null;
  const fileOf = (i) => trackedTests(i).find((x) => x.name === t.name)?.file ?? null;
  const named = issues.filter((i) => trackedTests(i).some((x) => x.name === t.name));
  let existing = named.find((i) => fileOf(i) === file);
  if (!existing && named.length === 1 && (file === null || fileOf(named[0]) === null)) existing = named[0];
  if (!existing) return { action: "create", title: issueTitle(t), body: issueBody(t, [run]) };
  // A filed failure adopting a file-less issue records its file, so a
  // same-named test in another file no longer matches that issue — even when
  // the run is already listed (it gets its own issue instead of a noop).
  let body = String(existing.body ?? "");
  const grouped = trackedTests(existing).length > 1;
  const adopt = file !== null && fileOf(existing) === null;
  if (adopt && grouped) {
    // A grouped issue records each test's file on a marker line right after
    // that test's marker, so only this test adopts the file.
    const lines = body.split("\n");
    const at = lines.indexOf(markerFor(t.name));
    lines.splice(at + 1, 0, `<!-- intermittent-test-file: ${file} -->`);
    body = lines.join("\n");
  } else if (adopt) {
    const fileLine = `Test file: \`${file}\``;
    const at = body.indexOf("## Failing runs");
    body = at >= 0 ? `${body.slice(0, at)}${fileLine}\n\n${body.slice(at)}` : `${body}\n\n${fileLine}`;
  }
  // A whole-URL match: run `…/runs/123` is not the listed `…/runs/1234` (#2965).
  const listed = new RegExp(`(?:^|\\s)${escapeRe(run.url)}(?=$|\\s)`, "m").test(body);
  if (listed && !adopt) return { action: "noop", number: existing.number, reason: "run already listed" };
  const line = runLine(run);
  const next = listed ? body : body.includes(RUNS_END) ? body.replace(RUNS_END, `${line}\n${RUNS_END}`) : `${body}\n${line}`;
  // Only a NEW failing run reopens a closed issue: drain/backfill revisits
  // historical runs, and recording a file must not resurrect a resolved issue.
  return { action: "update", number: existing.number, body: next, reopen: !listed && reopensOnRecurrence(existing) };
}

// ---------------------------------------------------------------------------
// Run grouping, recurrence and dedupe (#3659)
// ---------------------------------------------------------------------------
//
// A change that breaks the test RUNNER (kills the process tree, crashes a
// worker, hangs a file) makes every test in the affected files fail on a run
// whose diff touches none of them. Filed per test, one such branch produced 41
// "intermittent" issues for pure functions that cannot be intermittent. So:
//
// 1. Group by run: a run with more than RUN_BREAKAGE_MAX_TESTS suspects, or
//    suspects in more than one file, is a run-level breakage of that branch.
//    Nothing is filed for it (the branch's own red CI is its signal).
// 2. Require recurrence: a first sighting goes to the candidate ledger (one
//    issue, label LEDGER_LABEL, not gated). It becomes an `intermittent-test`
//    issue only once it has failed on two DIFFERENT branches, or once on the
//    default branch. A single feature branch failing repeatedly is that
//    branch's defect.
// 3. Dedupe: tests promoted together with an identical failing-run list share
//    one issue (one marker line per test).

export const RUN_BREAKAGE_MAX_TESTS = 3;
export const LEDGER_LABEL = "intermittent-test-ledger";
export const LEDGER_TITLE = "Intermittent-test watcher: candidate ledger";
export const LEDGER_MAX_AGE_DAYS = 30;
export const LEDGER_MAX_ENTRIES = 400;
// GitHub rejects issue bodies over 65,536 characters; keep headroom.
export const LEDGER_MAX_BODY_CHARS = 60000;
// A candidate needs at most a handful of runs to show recurrence.
export const LEDGER_MAX_RUNS = 10;
const LEDGER_BEGIN = "<!-- ledger:begin -->";
const LEDGER_END = "<!-- ledger:end -->";
const FILE_MARKER_RE = /^<!-- intermittent-test-file: (.+) -->$/;

/** Whether one run's suspected failures are a run-level breakage, not flakes. */
export function runBreakage(suspects) {
  // An unknown file (a log-only sighting) is no evidence of a second file.
  const files = new Set(suspects.map((t) => t.file ?? null).filter((f) => f !== null));
  if (suspects.length > RUN_BREAKAGE_MAX_TESTS)
    return { breakage: true, reason: `${suspects.length} tests failed in one run (more than ${RUN_BREAKAGE_MAX_TESTS})` };
  if (files.size > 1) return { breakage: true, reason: `tests failed in ${files.size} files in one run` };
  return { breakage: false };
}

/** Whether a candidate's runs make it a suspected intermittent failure. */
export function recurs(runs, defaultBranch) {
  // A default-branch sighting counts only from a run on the base repo itself:
  // a fork's pull_request run can carry a head_branch named like the default
  // branch. Old ledger runs without `onBase` count as not-on-base.
  if (runs.some((r) => defaultBranch && r.onBase === true && r.branch === defaultBranch)) return true;
  // A branch is its head repository plus its name (#3841): the same name in a
  // fork and in the base repo is two branches. A legacy run without `headRepo`
  // could be from any repo, so it never counts as a branch (fail closed).
  const pairs = new Set();
  for (const r of runs) {
    if (r.headRepo) pairs.add(`${String(r.headRepo).toLowerCase()}:${r.branch}`);
  }
  const count = pairs.size;
  return count >= 2;
}

/** Every test an issue tracks: [{ name, file }]. One per marker line. */
export function trackedTests(issue) {
  const lines = String(issue.body ?? "").split("\n");
  const out = [];
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(MARKER_RE);
    if (!m) continue;
    const f = (lines[i + 1] ?? "").match(FILE_MARKER_RE);
    out.push({ name: m[1], file: f ? f[1] : null });
  }
  // A single-test issue records its file in the visible `Test file:` line.
  if (out.length === 1 && out[0].file === null) out[0].file = trackedFile(issue);
  return out;
}

/** The body of one issue for several tests sharing an identical run list. */
export function groupIssueBody(tests, runs) {
  return [
    ...tests.flatMap((t) => [markerFor(t.name), t.file ? `<!-- intermittent-test-file: ${t.file} -->` : null]),
    `${tests.length} tests failed together on the same runs, whose changes touch neither the tests nor the code they test, so they are one suspected **intermittent** failure (probably a shared cause).`,
    "",
    "## Tests",
    "",
    ...tests.map((t) => `- \`${t.name}\`${t.file ? ` (\`${t.file}\`)` : ""}`),
    "",
    "AGENTS.md: there is no such thing as a flaky test, and no test retries. Root-cause it (product or test defect) and close this issue with a fix PR that carries a red/green reproduction. This issue is never closed automatically; the watcher appends every further failure below.",
    "",
    "## Failing runs",
    "",
    RUNS_BEGIN,
    ...runs.map(runLine),
    RUNS_END,
    "",
    "_Maintained by `scripts/intermittent-tests.mjs` (https://github.com/nanobpm/nano-bpm/issues/2528)._",
  ]
    .filter((l) => l !== null)
    .join("\n");
}

/** Candidate entries [{ name, file, runs }] from the ledger issue body. */
export function parseLedger(body) {
  const s = String(body ?? "");
  const a = s.indexOf(LEDGER_BEGIN);
  const b = s.indexOf(LEDGER_END);
  if (a < 0 || b < a) return [];
  const json = s.slice(a + LEDGER_BEGIN.length, b).replace(/^\s*```json\s*/, "").replace(/\s*```\s*$/, "");
  try {
    const v = JSON.parse(json);
    return Array.isArray(v) ? v.filter((e) => e && typeof e.name === "string" && Array.isArray(e.runs)) : [];
  } catch {
    return [];
  }
}

/** The ledger issue body for these entries. */
export function ledgerBody(entries) {
  return [
    "First sightings of suspected intermittent test failures (#3659). A test here has failed on only one feature branch, which is that branch's own defect until it recurs. It becomes an `intermittent-test` issue once it fails on a second branch or on the default branch. Maintained by `scripts/intermittent-tests.mjs`; do not edit by hand.",
    "",
    LEDGER_BEGIN,
    "```json",
    // Escape < and > so no test name can forge a ledger delimiter.
    JSON.stringify(entries, null, 1).replace(/</g, "\\u003c").replace(/>/g, "\\u003e"),
    "```",
    LEDGER_END,
  ].join("\n");
}

/**
 * Drop stale candidates (no run in maxAgeDays), keep each candidate's newest
 * maxRuns runs, and cap the ledger by entry count and by serialized body size
 * (so saving never exceeds GitHub's issue-body limit), newest kept.
 */
export function pruneLedger(
  entries,
  today,
  { maxAgeDays = LEDGER_MAX_AGE_DAYS, maxEntries = LEDGER_MAX_ENTRIES, maxRuns = LEDGER_MAX_RUNS, maxBodyChars = LEDGER_MAX_BODY_CHARS } = {},
) {
  const cutoff = new Date(Date.parse(today) - maxAgeDays * 86400000).toISOString().slice(0, 10);
  const last = (e) => e.runs.reduce((m, r) => (String(r.date ?? "") > m ? String(r.date ?? "") : m), "");
  const kept = entries
    .filter((e) => last(e) >= cutoff)
    .map((e) => {
      // Chronological (stable for equal dates), so out-of-order drains and
      // backfills never evict a newer run.
      const runs = [...e.runs].sort((a, b) => (String(a.date ?? "") < String(b.date ?? "") ? -1 : String(a.date ?? "") > String(b.date ?? "") ? 1 : 0));
      return runs.length > maxRuns ? { ...e, runs: runs.slice(runs.length - maxRuns) } : { ...e, runs };
    })
    .sort((x, y) => (last(y) > last(x) ? 1 : last(y) < last(x) ? -1 : 0))
    .slice(0, maxEntries);
  while (kept.length > 0 && ledgerBody(kept).length > maxBodyChars) kept.pop();
  return kept;
}

/** The runs within LEDGER_MAX_AGE_DAYS of run (undated runs always count). */
function windowRuns(runs, run) {
  const t = Date.parse(run.date ?? "");
  if (Number.isNaN(t)) return runs;
  return runs.filter((r) => {
    const u = Date.parse(r.date ?? "");
    return Number.isNaN(u) || Math.abs(u - t) <= LEDGER_MAX_AGE_DAYS * 86400000;
  });
}

const runKey = (runs) => [...new Set(runs.map((r) => r.url))].sort().join("\n");

/**
 * The ledger entry for test t, with the same identity rules as planUpsert:
 * name + file, else a unique same-named entry when either side is file-less
 * (a log-only sighting). A filed sighting adopts its file onto the entry.
 */
function ledgerEntryFor(entries, t) {
  const file = t.file ?? null;
  const named = entries.filter((e) => e.name === t.name);
  let e = named.find((x) => (x.file ?? null) === file);
  if (!e && named.length === 1 && (file === null || (named[0].file ?? null) === null)) e = named[0];
  if (e && file !== null && (e.file ?? null) === null) e.file = file;
  return e ?? null;
}

/**
 * Pure plan for one run's suspected failures. Returns
 *   { breakage: null | reason, actions: [{ tests, action, ... }], ledger }
 * where `actions` are issue writes (create / update / noop, see planUpsert)
 * and `ledger` the new candidate entries.
 */
export function planRun({ issues, ledger, suspects, run, defaultBranch }) {
  const b = runBreakage(suspects);
  if (b.breakage) return { breakage: b.reason, actions: [], ledger };
  const actions = [];
  // Expired candidates must not count towards recurrence: prune first.
  const live = run.date ? pruneLedger(ledger, run.date) : ledger;
  let next = live.map((e) => ({ ...e, runs: [...e.runs] }));
  // Each update is applied to this view so a later suspect on the same issue
  // (a grouped issue) builds on it instead of overwriting it.
  const view = issues.map((i) => ({ ...i }));
  const promote = [];
  for (const t of suspects) {
    const up = planUpsert(view, t, run);
    if (up.action !== "create") {
      if (up.action === "update") view.find((i) => i.number === up.number).body = up.body;
      actions.push({ tests: [t.name], ...up });
      continue;
    }
    let e = ledgerEntryFor(next, t);
    if (!e) {
      e = { name: t.name, file: t.file ?? null, runs: [] };
      next.push(e);
    }
    if (!e.runs.some((r) => r.url === run.url)) e.runs.push(run);
    if (recurs(windowRuns(e.runs, run), defaultBranch)) promote.push(e);
    else actions.push({ tests: [t.name], action: "candidate", runs: e.runs.length });
  }
  next = next.filter((e) => !promote.includes(e));
  const groups = new Map();
  for (const e of promote) {
    const k = runKey(e.runs);
    if (!groups.has(k)) groups.set(k, []);
    groups.get(k).push(e);
  }
  for (const g of groups.values()) {
    const runs = g[0].runs;
    if (g.length === 1) actions.push({ tests: [g[0].name], action: "create", title: issueTitle(g[0]), body: issueBody(g[0], runs) });
    else
      actions.push({
        tests: g.map((e) => e.name),
        action: "create",
        title: issueTitle({ name: `${g.length} tests failing together (${g[0].name}, …)` }),
        body: groupIssueBody(g, runs),
      });
  }
  return { breakage: null, actions, ledger: next };
}

// ---------------------------------------------------------------------------
// GitHub I/O (thin; everything above is pure and tested)
// ---------------------------------------------------------------------------

function gh(args, { input } = {}) {
  return execFileSync("gh", args, { encoding: "utf8", input, maxBuffer: 1 << 30, stdio: ["pipe", "pipe", "pipe"] });
}
const ghJson = (args) => JSON.parse(gh(args));

const sleepMs = (ms) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);

/**
 * Run `fn` up to `attempts` times with a linear backoff (#3841). Each failure
 * is logged as a ::warning:: annotation; the last one is rethrown, so a lasting
 * failure still fails the caller loudly.
 */
export function withRetry(fn, { attempts = 3, label = "operation", log = console.error, sleep = sleepMs, backoffMs = 2000 } = {}) {
  for (let i = 1; ; i++) {
    try {
      return fn();
    } catch (e) {
      const msg = String(e?.message ?? e).split("\n")[0];
      log(`::warning::${label} failed (attempt ${i}/${attempts}): ${msg}`);
      if (i >= attempts) throw e;
      sleep(backoffMs * i);
    }
  }
}

/**
 * The repository's default branch, read from the repository endpoint. The
 * workflow-run payload's `repository` is a minimal object without
 * `default_branch`, so it must not be the source. Never guesses `main`: an
 * unreadable answer returns null, which disables the default-branch shortcut
 * in `recurs` (fail closed: recurrence then needs two branches).
 */
export function repoDefaultBranch(repo, getJson) {
  try {
    const b = getJson(`repos/${repo}`)?.default_branch;
    return typeof b === "string" && b.length > 0 ? b : null;
  } catch {
    return null;
  }
}

function runLogs(repo, id) {
  try {
    return gh(["run", "view", String(id), "-R", repo, "--log-failed"]);
  } catch {
    return gh(["run", "view", String(id), "-R", repo, "--log"]);
  }
}

function junitFromArtifacts(repo, id) {
  const arts = ghJson(["api", `repos/${repo}/actions/runs/${id}/artifacts`, "--jq", "[.artifacts[] | select(.name | test(\"^junit\")) | .name]"]);
  if (arts.length === 0) return [];
  const dir = mkdtempSync(join(process.env.RUNNER_TEMP ?? tmpdir(), "junit-"));
  try {
    const out = [];
    for (const name of arts) {
      try {
        gh(["run", "download", String(id), "-R", repo, "-n", name, "-D", join(dir, name)]);
      } catch {
        continue;
      }
      const walk = (d) => {
        for (const f of readdirSync(d)) {
          const p = join(d, f);
          if (statSync(p).isDirectory()) walk(p);
          else if (f.endsWith(".xml")) out.push(...parseJunit(readFileSync(p, "utf8")));
        }
      };
      walk(join(dir, name));
    }
    return out;
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

// A rename changes both paths: a test still importing the old name breaks.
export const FILES_JQ = "[.files[] | .filename, (.previous_filename // empty)]";

/**
 * Where the run's change is diffed from. A `pull_request` run's
 * `pull_requests` array is often EMPTY (a PR whose base is not the default
 * branch, a closed PR, a fork): the head commit alone then hides every earlier
 * commit of the PR, so a guard broken in commit 1 and still red in commit 3
 * was filed as intermittent (#2680). `pulls` are the PRs that contain the head
 * commit (`commits/{sha}/pulls`). Only a `pull_request`/`pull_request_target`
 * run consults them, and only an OPEN PR whose head is this commit/branch: a
 * push to main lists the MERGED PR (base main), and `main...<main head>` is
 * an empty diff that would file every real red on main as intermittent.
 * Returns { compare: "<base>...<head>" } or { commit: sha }.
 */
const PR_EVENTS = new Set(["pull_request", "pull_request_target"]);

export function changeSource(run, pulls = []) {
  const pr = run.pull_requests?.[0];
  if (pr?.base?.sha) return { compare: `${pr.base.sha}...${run.head_sha}` };
  if (!PR_EVENTS.has(run.event)) return { commit: run.head_sha };
  const all = Array.isArray(pulls) ? pulls : [];
  const open = all.filter((p) => p?.state === "open");
  const own = open.find((p) => p?.head?.sha === run.head_sha) ?? open.find((p) => p?.head?.ref === run.head_branch);
  if (own?.base?.ref) return { compare: `${own.base.ref}...${run.head_sha}` };
  // A closed PR whose head is exactly this run's: its recorded base sha pins
  // the whole-PR diff (the base ref may now contain the merged head).
  const closed = all.find((p) => p?.state !== "open" && p?.head?.sha === run.head_sha && p?.base?.sha);
  if (closed) return { compare: `${closed.base.sha}...${run.head_sha}` };
  // No recoverable PR diff: refuse rather than classify against one commit.
  return { unknown: true };
}

function changedFiles(repo, run) {
  // No try/catch: an unavailable diff is not evidence that the change is
  // unrelated, so the run fails loudly instead of classifying everything.
  const pulls = run.pull_requests?.[0]?.base?.sha || !PR_EVENTS.has(run.event) ? [] : ghJson(["api", `repos/${repo}/commits/${run.head_sha}/pulls`]);
  const src = changeSource(run, pulls);
  if (src.unknown) throw new Error(`run ${run.id}: pull_request run whose PR diff cannot be recovered; refusing to classify`);
  if (src.compare) return ghJson(["api", `repos/${repo}/compare/${src.compare}`, "--jq", FILES_JQ]);
  return ghJson(["api", `repos/${repo}/commits/${src.commit}`, "--jq", FILES_JQ]);
}

/**
 * The repository's file list at `sha`. No try/catch: an unavailable tree is
 * missing evidence, not an empty repository, so it must not let a failure
 * through as a suspect (#2744); the fail-safe classifier turns it into a red.
 */
function repoFilesAt(repo, sha) {
  return ghJson(["api", `repos/${repo}/git/trees/${sha}?recursive=1`, "--jq", "[.tree[] | select(.type == \"blob\") | .path]"]);
}

/**
 * True when a `gh api` error is a definite 404 (the path does not exist).
 * Only gh's stderr status is trusted: `execFileSync` echoes the command
 * arguments into `err.message`, so a path containing "Not Found" or "HTTP 404"
 * would otherwise turn a 502 into a false absence (#2744).
 */
export function isNotFound(err) {
  return /\(HTTP 404\)/.test(String(err?.stderr ?? ""));
}

/**
 * A file's text at `sha`, or null when it definitely does not exist. Any other
 * lookup error throws: unavailable attribution is not absent evidence (#2744).
 */
function fileAt(repo, path, sha) {
  try {
    return gh(["api", `repos/${repo}/contents/${path}?ref=${sha}`, "-H", "Accept: application/vnd.github.raw"]);
  } catch (e) {
    if (isNotFound(e)) return null;
    throw e;
  }
}

function trackedIssues(repo) {
  return ghJson(["issue", "list", "-R", repo, "--label", LABEL, "--state", "all", "--limit", "1000", "--json", "number,state,stateReason,body,title"]);
}

function ensureLabel(repo) {
  try {
    gh(["label", "create", LABEL, "-R", repo, "--color", "B60205", "--description", "Suspected intermittent test failure (#2528); closed only by a red/green fix PR"]);
  } catch {
    /* exists */
  }
}

/**
 * The gh writes for an `update` plan, in order. Reopen comes BEFORE recording
 * the run: once the body lists the run, planUpsert no-ops it, so an edit that
 * landed before a failed reopen would leave the recurrence closed forever.
 */
export function updateCommands(repo, plan) {
  const cmds = [];
  if (plan.reopen) cmds.push([["issue", "reopen", String(plan.number), "-R", repo], undefined]);
  cmds.push([["issue", "edit", String(plan.number), "-R", repo, "--body-file", "-"], plan.body]);
  return cmds;
}

/**
 * Identity of a parsed failure (#2680). `exact` names the test fully, so two
 * failures sharing it are the same test: a Rust `binary test` (or a plain
 * cargo-test path, its own invocation), or a node test's `file :: suite > leaf`
 * with its whole suite ancestry. `leaf`, `file` and `segs` let a LESS
 * qualified alias (no file, or fewer suites) bridge to the ONE more qualified
 * test it can be. Rust names never bridge: a nextest failure carries its
 * binary, and a cargo-test failure outside nextest's blocks is a separate
 * invocation (another job), never an alias of a nextest one.
 */
export function identityKeys(t) {
  const c = canonicalTest(t);
  if (c.framework === "nextest" || c.framework === "cargo") {
    const exact = c.binary ? `rust:${c.binary} ${c.test}` : `cargo:${c.test}`;
    return { exact, rust: true, leaf: null, file: null, segs: [] };
  }
  const segs = String(c.name)
    .split(" > ")
    .filter((s) => s !== c.file && !/[\\/].*\.[cm]?[jt]sx?$/.test(s));
  const leaf = segs[segs.length - 1] ?? String(c.name);
  return { exact: `node:${c.file ?? ""}::${segs.join(" > ")}`, rust: false, leaf, file: c.file ?? null, segs };
}

const isSuffix = (short, long) => short.length <= long.length && short.every((s, i) => s === long[long.length - short.length + i]);
const qualification = (k) => (k.file ? 1 : 0) + k.segs.length;

/**
 * Whether node identity `o` can name the test `k` names, and says more about
 * it: the same leaf, no conflicting file, nested suites agreeing on the
 * shorter ancestry, and `o` adds suites or a file `k` lacks.
 */
function refines(o, k) {
  if (o.rust || k.rust || o.exact === k.exact || o.leaf !== k.leaf) return false;
  if (o.file && k.file && o.file !== k.file) return false;
  if (!isSuffix(k.segs, o.segs) && !isSuffix(o.segs, k.segs)) return false;
  return o.segs.length > k.segs.length || (!!o.file && !k.file);
}

/** Whether two node identities can name one test: same leaf, no file conflict, nested suites. */
function compatible(a, b) {
  if (a.rust || b.rust) return a.exact === b.exact;
  if (a.leaf !== b.leaf) return false;
  if (a.file && b.file && a.file !== b.file) return false;
  return isSuffix(a.segs, b.segs) || isSuffix(b.segs, a.segs);
}

/**
 * Merge the failures of one run into one identity per test (#2680) and
 * classify each identity once. `classifyOne(t)` returns { intermittent,
 * reason }. Failures sharing an exact key are one test; a less qualified
 * alias joins the one more qualified test it can be, and when several could
 * be it, it is ambiguous and never a suspect (fail closed). Two groups merge
 * only when EVERY alias of one is compatible with every alias of the other,
 * so a partial alias never bridges conflicting files or suite ancestries.
 * A group is a suspect only when EVERY alias is: one alias tied to the change
 * makes the whole test the change's own failure.
 * Returns [{ t, c }], one per identity; `t` is the first alias (JUnit first).
 */
export function classifyFailures(failures, classifyOne) {
  const list = [...failures].map(canonicalTest);
  const keys = list.map(identityKeys);
  const parent = list.map((_, i) => i);
  const find = (i) => (parent[i] === i ? i : (parent[i] = find(parent[i])));
  const union = (a, b) => {
    parent[find(a)] = find(b);
  };
  const byExact = new Map();
  keys.forEach((k, i) => {
    if (byExact.has(k.exact)) union(i, byExact.get(k.exact));
    else byExact.set(k.exact, i);
  });
  const ambiguous = new Set();
  // Most qualified first, so a candidate's own aliases are already merged.
  const order = keys.map((_, i) => i).sort((x, y) => qualification(keys[y]) - qualification(keys[x]));
  for (const i of order) {
    const cands = new Set();
    keys.forEach((o, j) => {
      if (refines(o, keys[i]) && find(j) !== find(i)) cands.add(find(j));
    });
    if (cands.size === 1) {
      const target = [...cands][0];
      const mine = keys.filter((_, j) => find(j) === find(i));
      const theirs = keys.filter((_, j) => find(j) === target);
      if (mine.every((a) => theirs.every((b) => compatible(a, b)))) union(i, target);
      else ambiguous.add(i);
    } else if (cands.size > 1) ambiguous.add(i);
  }
  const groups = new Map();
  list.forEach((t, i) => {
    const r = find(i);
    if (!groups.has(r)) groups.set(r, []);
    groups.get(r).push(t);
  });
  const ambiguousRoots = new Set([...ambiguous].map(find));
  const out = [];
  for (const [r, members] of groups) {
    // The group's identity: the first alias, completed with a file any other
    // alias supplied, so a log-only alias never drops a JUnit-known file.
    const withFile = members.find((m) => m.file);
    const t = members[0].file || !withFile ? members[0] : { ...members[0], file: withFile.file };
    if (ambiguousRoots.has(r)) {
      out.push({ t, c: { intermittent: false, reason: "ambiguous identity: a less qualified alias matches several tests" } });
      continue;
    }
    let c = null;
    for (const m of members) {
      const mc = classifyOne(m);
      if (!mc.intermittent) {
        c = mc;
        break;
      }
      c ??= mc;
    }
    out.push({ t, c });
  }
  return out;
}

/**
 * The failures of one run, one per exact identity (JUnit first). Aliases that
 * differ in file, suite or binary are kept so classifyFailures sees them all.
 */
export function collectFailures(junit, logged) {
  const byExact = new Map();
  for (const t of [...junit, ...logged].map(canonicalTest)) {
    const k = identityKeys(t).exact;
    if (!byExact.has(k)) byExact.set(k, t);
  }
  return [...byExact.values()];
}

/**
 * Build failures in a log (`error: could not compile `crate` …` and
 * `error: failed to run custom build command for `crate vX` `, and
 * pre-compilation failures such as `error: failed to parse manifest …` or
 * `error: no matching package …`), outside
 * nextest's own failure blocks. A build failure is never a test, so no test
 * classifier sees it: it is always a real red, reported on its own (#2744).
 */
export function parseBuildFailures(log) {
  const mask = nextestBlockMask(log);
  const out = [];
  log.split("\n").forEach((raw, i) => {
    if (mask[i]) return;
    // Cargo prints these diagnostics at column 0; test output quoting them
    // (TAP YAML blocks, spec-reporter messages, panic text) is always
    // indented, so every matcher below is anchored without leading space.
    const line = stripAnsi(stripLogPrefix(raw));
    let crate;
    let name;
    const m = line.match(/^error: could not compile `([^`]+)`(.*)$/);
    const bs = line.match(/^error: failed to run custom build command for `([^`\s]+)[^`]*`/);
    if (m) {
      const target = m[2].match(/^ \(([^)]+)\)/);
      crate = m[1];
      name = target ? `${m[1]} (${target[1]})` : m[1];
    } else if (bs) {
      crate = bs[1];
      name = `${bs[1]} (build script)`;
    } else {
      // Pre-compilation cargo failures (manifest parse/load, dependency
      // resolution, lock file out of date under --locked, MSRV rejection in
      // both cargo wordings) emit neither summary above. An allow-list, not
      // "any `error:` line": TAP/YAML test output also carries `error:` keys. rustc's own diagnostics carry a
      // code (`error[E…]`) and test-run summaries ("test failed", "N targets
      // failed", "test run failed") never match these phrasings.
      const pre = line.match(/^error: ((?:failed to (?!run custom build command)|no matching package |rustc \S+ is not supported by the following packages?|the lock file .* needs to be updated|package `[^`]+` cannot be built because it requires rustc ).*?)\s*$/);
      // Fatal toolchain errors that may arrive without a `could not compile`
      // summary (truncated log, OOM-killed cargo): linker failures, a rustc
      // process that crashed or was killed, a linker that cannot be run
      // (#3065). A crashed *test binary* also prints "process didn't exit
      // successfully", so only a `rustc` invocation counts.
      const fatal = !pre && line.match(/^error: ((?:linking with `[^`]+` failed|could not exec the linker `[^`]+`|could not find `Cargo\.toml`|process didn't exit successfully: `(?:(?:\S*[\\/])?sccache(?:\.exe)?\s+)?(?:\S*[\\/])?rustc(?:\.exe)?(?:\s[^`]*)?` \(([^)]+)\)).*?)\s*$/);
      if (!pre && !fatal) return;
      name = pre ? `cargo: ${pre[1]}` : fatal[2] ? `cargo: rustc did not exit successfully (${fatal[2]})` : `cargo: ${fatal[1]}`;
    }
    if (!out.some((b) => b.name === name)) out.push({ name, framework: "build", crate });
  });
  return out;
}

/**
 * Classify one failure, fail-safe: a classifier that cannot decide (throws)
 * reports a real red, never a suspect (#2744). Suppression into an
 * intermittent issue needs positive evidence; missing evidence is red.
 */
export function failSafe(classifyOne) {
  return (t) => {
    try {
      const c = classifyOne(t);
      if (!c || typeof c.intermittent !== "boolean") return { intermittent: false, reason: "unattributed: the classifier returned no verdict" };
      return c;
    } catch (e) {
      // A missing install is not an uncertain classification: fail loudly (#3248).
      if (e instanceof MissingScriptsDepsError) throw e;
      return { intermittent: false, reason: `unattributed: ${e?.message ?? e}` };
    }
  };
}

/**
 * Every verdict for one run's log (pure): each test failure classified
 * fail-safe, plus each build failure as an unconditional real red.
 * Returns [{ t, c }].
 */
export function runVerdicts(logText, failures, classifyOne) {
  const builds = parseBuildFailures(logText).map((t) => ({ t, c: { intermittent: false, reason: "build failure: always a real red" } }));
  return [...classifyFailures(failures, failSafe(classifyOne)), ...builds];
}

/**
 * One failure's verdict with attribution lookups (injected, so the fail-safe
 * path is testable). `repoFiles()` and `fileAt(path)` must THROW when the
 * lookup is unavailable (`fileAt` returns null only for a definite absence):
 * wrapped by `failSafe` in `runVerdicts`, that throw becomes a real red rather
 * than a suspect attributed on missing evidence (#2744).
 */
export function suspectClassifier({ changed, ctxFor, repoFiles: listFiles, fileAt: readFile }) {
  // The tree lookup runs at most once per run: a failure is cached and
  // rethrown for every later suspect (still a real red via `failSafe`)
  // instead of repeating the failing request per suspect (#2744).
  let repoFiles = null;
  let listError = null;
  // One remote read per file and one closure per crate in this run.
  const fileCache = new Map();
  const cachedFileAt = (path) => {
    if (!fileCache.has(path)) {
      // A failed lookup is cached too and rethrown for every later suspect
      // (still a real red via `failSafe`), not re-requested per suspect.
      try {
        fileCache.set(path, { ok: readFile(path) });
      } catch (e) {
        fileCache.set(path, { err: e });
      }
    }
    const r = fileCache.get(path);
    if ("err" in r) throw r.err;
    return r.ok;
  };
  // One closure per crate in this run, its failure included (#3605): an
  // unknown closure is rethrown for every later suspect of that crate (still a
  // real red via `failSafe`) rather than re-resolved per suspect.
  const closures = new Map();
  const closureOf = (crate) => {
    if (!closures.has(crate)) {
      try {
        closures.set(crate, { ok: rustPathDepDirs(crate, repoFiles, cachedFileAt) });
      } catch (e) {
        closures.set(crate, { err: e });
      }
    }
    const r = closures.get(crate);
    if ("err" in r) throw r.err;
    return r.ok;
  };
  return (t) => {
    const ctx = ctxFor(t);
    const c = classify(t, changed, ctx);
    if (!c.intermittent) return c;
    // Only a suspect costs the tree and source lookups.
    if (listError) throw listError;
    if (repoFiles === null) {
      try {
        repoFiles = listFiles();
      } catch (e) {
        listError = e;
        throw e;
      }
    }
    const srcPath = testSourcePath(inferredIdentity(t, ctx.excerpt), repoFiles);
    const browser = t.framework === "junit" || t.framework === "playwright";
    const subjectDirs = !browser ? [] : e2eSubjectDirs(srcPath, repoFiles, cachedFileAt);
    const rust = (t.framework === "nextest" || t.framework === "cargo") && t.binary;
    const suiteCrate = browser && subjectDirs.length > 0 ? e2eSuiteCrate(srcPath, repoFiles, cachedFileAt) : undefined;
    let crateDirs = rust ? closureOf(t.binary.split("::")[0]) : undefined;
    if (suiteCrate) {
      crateDirs = closureOf(suiteCrate);
      // Unknown closure: uncertain, so fail safe (a real red), never intermittent.
      if (crateDirs === undefined) throw new Error(`cannot determine the Cargo closure of ${suiteCrate} for ${srcPath}: classification is uncertain`);
    }
    return classify(t, changed, { ...ctx, repoFiles, subjectDirs, crateDirs, source: srcPath ? cachedFileAt(srcPath) : null });
  };
}

/**
 * The per-failure context builder for a run's workflow. A failed workflow or
 * action lookup must not abort the run nor attribute on missing evidence: the
 * error is captured and rethrown from every `ctxFor` call, so `failSafe`
 * reports each failure as a real red (#2744).
 */
export function workflowContext(workflowPath, readFile, excerptFor) {
  let workflowSource;
  let lookupError = null;
  try {
    workflowSource = workflowPath
      ? harnessSource(readFile(workflowPath) ?? undefined, (n) => readFile(`.github/actions/${n}/action.yml`) ?? readFile(`.github/actions/${n}/action.yaml`))
      : undefined;
  } catch (e) {
    lookupError = e;
  }
  return (t) => {
    if (lookupError) throw lookupError;
    return { workflowPath, workflowSource, excerpt: excerptFor(t) };
  };
}

/** Process one failed run. Returns the planned/applied actions. */
export function processRun(repo, id, { dryRun = false, issues = null, ledger = null, log = console.log } = {}) {
  const run = ghJson(["api", `repos/${repo}/actions/runs/${id}`]);
  if (run.conclusion !== "failure") {
    log(`run ${id}: conclusion ${run.conclusion}, nothing to do`);
    return [];
  }
  const logText = runLogs(repo, id);
  // One per exact identity, not per name: file-distinct failures and richer
  // log aliases must all reach classifyFailures (#2680).
  const all = collectFailures(junitFromArtifacts(repo, id), parseLog(logText));
  if (all.length === 0) {
    for (const b of parseBuildFailures(logText)) log(`run ${id}: real red: build failure ${b.name}`);
    log(`run ${id}: no failing tests found (non-test failure)`);
    return [];
  }
  const changed = changedFiles(repo, run);
  const ref = { url: run.html_url, branch: run.head_branch, headRepo: run.head_repository?.full_name, sha: run.head_sha, event: run.event, onBase: run.head_repository?.full_name === repo && run.event !== "pull_request", date: String(run.created_at).slice(0, 10) };
  const known = issues ?? trackedIssues(repo);
  const book = ledger ?? loadLedger(repo);
  const ctxFor = workflowContext(run.path, (path) => fileAt(repo, path, run.head_sha), (t) => failureExcerpt(logText, t, all));
  const classifyOne = suspectClassifier({
    changed,
    ctxFor,
    repoFiles: () => repoFilesAt(repo, run.head_sha),
    fileAt: (path) => fileAt(repo, path, run.head_sha),
  });
  const suspects = [];
  for (const { t, c } of runVerdicts(logText, all, classifyOne)) {
    if (!c.intermittent) log(`run ${id}: skip ${t.name}: ${c.reason}`);
    else suspects.push(t);
  }
  if (suspects.length === 0) return [];
  const plan = planRun({ issues: known, ledger: book.entries, suspects, run: ref, defaultBranch: repoDefaultBranch(repo, (path) => ghJson(["api", path])) });
  if (plan.breakage) {
    log(`run ${id}: run-level breakage on branch ${ref.branch} (${plan.breakage}): filing nothing`);
    return [{ action: "breakage", branch: ref.branch, reason: plan.breakage }];
  }
  if (!dryRun && plan.actions.some((a) => a.action === "create" || a.action === "update")) ensureLabel(repo);
  for (const a of plan.actions) {
    log(`run ${id}: ${a.action} ${a.number ? `#${a.number} ` : ""}${a.tests.join(", ")}`);
    if (a.action === "create") {
      const number = dryRun
        ? -(known.length + 1)
        : Number(gh(["issue", "create", "-R", repo, "--title", a.title, "--label", LABEL, "--body-file", "-"], { input: a.body }).trim().split("/").pop());
      known.push({ number, state: "OPEN", body: a.body });
    } else if (a.action === "update") {
      if (!dryRun) {
        for (const [args, input] of updateCommands(repo, a)) gh(args, { input });
      }
      const i = known.find((x) => x.number === a.number);
      i.body = a.body;
      if (a.reopen) i.state = "OPEN";
    }
  }
  const entries = pruneLedger(plan.ledger, ref.date);
  if (JSON.stringify(entries) !== JSON.stringify(book.entries)) {
    book.entries = entries;
    if (!dryRun) saveLedger(repo, book);
  }
  return plan.actions.map(({ tests, ...rest }) => ({ test: tests.join(", "), ...rest }));
}

/** The candidate ledger issue: { number | null, entries }. */
function loadLedger(repo) {
  const found = ghJson(["issue", "list", "-R", repo, "--label", LEDGER_LABEL, "--state", "open", "--limit", "5", "--json", "number,body"]);
  const i = [...found].sort((a, b) => a.number - b.number)[0];
  return { number: i ? i.number : null, entries: i ? parseLedger(i.body) : [] };
}

function saveLedger(repo, book) {
  const body = ledgerBody(book.entries);
  if (book.number) {
    // An edit is idempotent, so a transient failure is safe to retry.
    withRetry(() => gh(["issue", "edit", String(book.number), "-R", repo, "--body-file", "-"], { input: body }), { label: "ledger save" });
    return;
  }
  try {
    gh(["label", "create", LEDGER_LABEL, "-R", repo, "--color", "FBCA04", "--description", "Candidate intermittent-test sightings awaiting recurrence (#3659)"]);
  } catch {
    /* exists */
  }
  // Not retried: a create that failed after GitHub accepted it would file a
  // duplicate ledger. Warn, then fail the run loudly.
  try {
    book.number = Number(gh(["issue", "create", "-R", repo, "--title", LEDGER_TITLE, "--label", LEDGER_LABEL, "--body-file", "-"], { input: body }).trim().split("/").pop());
  } catch (e) {
    console.error(`::warning::ledger create failed: ${String(e?.message ?? e).split("\n")[0]}`);
    throw e;
  }
}

/**
 * Re-process drained runs oldest first. Skips the triggering run and runs of
 * unwatched workflows. A run already listed in some issue is still reprocessed:
 * one issue write may have failed mid-run, and planUpsert is a no-op for every
 * test whose issue already lists the run. One run that
 * throws (expired logs, unfetchable compare) is logged and skipped so it cannot
 * wedge the rest; the ids that failed are returned and only warned about: a
 * drained run never fails the watcher (only the triggering run is fatal).
 */
export function drainRuns({ runs, triggerId, workflows, process, log = console.error }) {
  const failed = [];
  for (const r of [...runs].reverse()) {
    const id = r.databaseId;
    if (String(id) === String(triggerId)) continue;
    if (!workflows.includes(r.workflowName)) continue;
    try {
      process(id);
    } catch (e) {
      // A missing scripts/ install is an environment fault, not a per-run one:
      // swallowing it here would degrade the watcher to a warning (#3248).
      if (e instanceof MissingScriptsDepsError) throw e;
      log(`drain: run ${id} failed: ${String(e?.stderr || e?.message || e)}`);
      failed.push(id);
    }
  }
  return failed;
}

/**
 * Process backfill runs in the given order. A run that throws (expired logs,
 * unfetchable compare) is logged and the remaining runs are still processed
 * (#2966); a MissingScriptsDepsError is an environment fault and aborts.
 * Returns the failed runs as [{ id, error }].
 */
export function backfillRuns({ ids, process, log = console.error }) {
  const failed = [];
  for (const id of ids) {
    try {
      process(id);
    } catch (e) {
      if (e instanceof MissingScriptsDepsError) throw e;
      const error = String(e?.stderr || e?.message || e).trim();
      log(`backfill: run ${id} failed: ${error}`);
      failed.push({ id, error });
    }
  }
  return failed;
}

/**
 * Pure outcome of a backfill: each failed run becomes an ::error:: annotation
 * and a summary line, and the exit code is 1 when any run failed (after every
 * run was processed). Returns { exitCode, annotations, summary }.
 */
export function backfillOutcome({ repo, total, failed }) {
  const url = (id) => `https://github.com/${repo}/actions/runs/${id}`;
  const oneLine = (m) => String(m).split("\n")[0];
  const annotations = failed.map((f) => `::error::backfill: run ${url(f.id)} could not be processed: ${oneLine(f.error)}`);
  const head = failed.length
    ? `${failed.length} of ${total} run(s) could not be processed:`
    : `all ${total} run(s) processed`;
  const lines = failed.map((f) => `- ${url(f.id)}: ${oneLine(f.error)}`);
  const summary = `## intermittent-tests (backfill)\n\n${[head, ...lines].join("\n")}\n`;
  return { exitCode: failed.length ? 1 : 0, annotations, summary };
}

/**
 * The `workflow_run.workflows` list of a watcher workflow file: the ONE list of
 * watched workflows (the drift-guard test reads it through this too).
 */
export function watchedWorkflows(yml) {
  const block = yml.match(/workflow_run:\n(?:\s*#.*\n)*\s*workflows:\n((?:\s+- .*\n)+)/);
  if (!block) return [];
  return block[1].split("\n").map((l) => l.replace(/^\s+- /, "").trim()).filter(Boolean);
}

/**
 * The workflows a drain covers: the watch file's list (this repository), else
 * an explicit newline-separated list (names may contain commas) (a caller's `watched-workflows`),
 * else only the triggering workflow. The trigger is always included.
 */
export function drainWorkflows({ trigger, watchFile, list }) {
  const ws = watchFile ? watchedWorkflows(watchFile) : String(list ?? "").split("\n").map((x) => x.trim()).filter(Boolean);
  return ws.includes(trigger) ? ws : [trigger, ...ws];
}

// ---------------------------------------------------------------------------
// Gate (#2531)
// ---------------------------------------------------------------------------

export const GATE_MAX_AGE_DAYS = 3;
const DAY_MS = 86400000;

/**
 * Pure age-gate decision. `issues` are the OPEN `intermittent-test` issues as
 * { number, title, createdAt, reopenedAt }, `reopenedAt` being the latest reopen
 * (absent or null: never reopened); `exempt` are the issue numbers the PR under
 * test closes. The age counts from the later of creation and latest reopen, so
 * a reopened issue gets its `maxAgeDays` again (#4533). An issue is overdue
 * when that age is STRICTLY more than `maxAgeDays` (exactly `maxAgeDays` still
 * passes). An issue with an unreadable time is treated as overdue (fail closed).
 * Returns { ok, overdue: [entry], exempted: [number], renewed: [entry] }, an
 * entry being { number, title, ageDays, reopenedAt } (`reopenedAt` null when
 * the age counts from creation); `renewed` are the issues that pass only
 * because they were reopened.
 */
export function planGate({ issues, now, maxAgeDays = GATE_MAX_AGE_DAYS, exempt = [] }) {
  if (!Array.isArray(issues)) throw new Error("gate: the intermittent-test issue list is unavailable; refusing to pass without evidence");
  if (!Number.isFinite(maxAgeDays) || maxAgeDays < 0) throw new Error(`gate: invalid max age ${maxAgeDays}`);
  const exemptSet = new Set(exempt.map(Number));
  const overdue = [];
  const exempted = [];
  const renewed = [];
  const maxAgeMs = maxAgeDays * DAY_MS;
  for (const i of issues) {
    const created = Date.parse(i.createdAt);
    const reopened = i.reopenedAt == null ? -Infinity : Date.parse(i.reopenedAt);
    const since = Math.max(created, reopened); // NaN if either is unreadable
    const ageMs = Number.isFinite(since) ? now - since : Infinity;
    const entry = { number: Number(i.number), title: i.title, ageDays: ageMs / DAY_MS, reopenedAt: reopened > created ? i.reopenedAt : null };
    if (!(ageMs > maxAgeMs)) {
      if (now - created > maxAgeMs) renewed.push(entry);
      continue;
    }
    if (exemptSet.has(Number(i.number))) {
      exempted.push(Number(i.number));
      continue;
    }
    overdue.push(entry);
  }
  overdue.sort((a, b) => b.ageDays - a.ageDays);
  return { ok: overdue.length === 0, overdue, exempted, renewed };
}

/** One report line for a planGate entry, saying when its age counts from a reopen. */
function gateEntryLine(repo, e) {
  const age = Number.isFinite(e.ageDays) ? `${e.ageDays.toFixed(1)} days` : "unknown age";
  const from = e.reopenedAt ? `, counted from its last reopen at ${e.reopenedAt}` : "";
  return `https://github.com/${repo}/issues/${e.number} (${age}${from}) ${e.title ?? ""}`.trimEnd();
}

/** The human-readable gate report (failure lists every overdue issue). */
export function gateReport(repo, plan, maxAgeDays = GATE_MAX_AGE_DAYS) {
  const lines = [];
  for (const n of plan.exempted) lines.push(`exempt: https://github.com/${repo}/issues/${n} is closed by this PR`);
  for (const e of plan.renewed) lines.push(`not overdue: ${gateEntryLine(repo, e)}`);
  if (plan.ok) {
    lines.push(`ok: no open ${LABEL} issue is older than ${maxAgeDays} days`);
    return lines.join("\n");
  }
  lines.push(`FAIL: ${plan.overdue.length} open ${LABEL} issue(s) older than ${maxAgeDays} days:`);
  for (const o of plan.overdue) lines.push(`  ${gateEntryLine(repo, o)}`);
  lines.push(
    "Fix the test or the code it exercises (red/green), in a PR that closes the issue (`Fixes #N`); that PR is exempt from this gate.",
    "Do NOT retry or re-run: AGENTS.md \"No Such Thing as Flaky Tests\" and \"No Test Retries\".",
  );
  return lines.join("\n");
}

/**
 * The PR numbers whose closing references exempt issues: the PR under test,
 * plus, for a merge-queue run, the PRs the batch carries. GitHub's native
 * queue names the PR in its ref (`gh-readonly-queue/main/pr-123-<sha>`);
 * Mergify's batch draft PR (`mergify/merge-queue/*`) carries its PRs in the
 * structured `pull_requests:` YAML metadata block of its body. Only that block
 * is read: `#N` references in titles or prose are NOT batch members. Missing or
 * unreadable metadata throws (fail closed).
 */
export function mergifyBatchMembers(body) {
  const text = String(body ?? "");
  const block = text.match(/^pull_requests:[ \t]*\r?\n((?:[ \t]+.*\r?\n?)*)/m);
  if (!block) throw new Error("Mergify batch PR body has no `pull_requests:` metadata; failing closed");
  const nums = [...block[1].matchAll(/^[ \t]*-[ \t]+number:[ \t]*(\d+)[ \t]*$/gm)].map((m) => Number(m[1]));
  if (nums.length === 0) throw new Error("Mergify batch PR metadata lists no pull requests; failing closed");
  return nums;
}

const MERGIFY_REF = /^(?:refs\/heads\/)?mergify\/merge-queue\//;
const MERGIFY_BOT = "mergify[bot]";

/**
 * Exempting PR numbers. Branch names are user-controlled, so a ref alone is
 * never trusted:
 * - native queue: only on a genuine `merge_group` event (no PR number);
 * - Mergify batch: only when `meta` (the PR as read from the GitHub API, not
 *   from CI inputs) is authored by the Mergify bot, from a branch in `repo`
 *   itself, on a `mergify/merge-queue/*` ref. An ordinary PR spoofing either
 *   prefix gets only its own exemptions.
 */
export function gatePrNumbers({ repo, pr, event, headRef, meta }) {
  const out = new Set();
  if (pr) out.add(Number(pr));
  if (event === "merge_group" && !pr) {
    const native = String(headRef ?? "").match(/^(?:refs\/heads\/)?gh-readonly-queue\/.+\/pr-(\d+)-[0-9a-f]+$/);
    if (native) out.add(Number(native[1]));
  }
  if (pr && isMergifyBatch(repo, meta)) {
    for (const n of mergifyBatchMembers(meta.body)) out.add(n);
  }
  out.delete(0);
  return [...out].filter(Number.isInteger);
}

/** True only for a PR the API reports as Mergify's own same-repo batch draft. */
export function isMergifyBatch(repo, meta) {
  if (!meta) return false;
  return (
    meta.authorLogin === MERGIFY_BOT &&
    meta.authorType === "Bot" &&
    String(meta.headRepo ?? "").toLowerCase() === String(repo ?? "").toLowerCase() &&
    MERGIFY_REF.test(String(meta.headRef ?? ""))
  );
}

const CLOSING_QUERY =
  "query($owner:String!,$name:String!,$pr:Int!){repository(owner:$owner,name:$name){pullRequest(number:$pr){closingIssuesReferences(first:100){nodes{number repository{nameWithOwner}}}}}}";

/** Issue numbers in `repo` that PR `pr` closes on merge (its closing references). */
function closingIssues(repo, pr) {
  const [owner, name] = repo.split("/");
  const nodes = ghJson(["api", "graphql", "-f", `query=${CLOSING_QUERY}`, "-f", `owner=${owner}`, "-f", `name=${name}`, "-F", `pr=${pr}`, "--jq", ".data.repository.pullRequest.closingIssuesReferences.nodes"]);
  return (nodes ?? []).filter((n) => n.repository?.nameWithOwner?.toLowerCase() === repo.toLowerCase()).map((n) => n.number);
}

// `last:1` is the most recent reopen: timeline items are in chronological order.
const OPEN_ISSUES_QUERY =
  "query($owner:String!,$name:String!,$label:String!,$endCursor:String){repository(owner:$owner,name:$name){issues(first:100,after:$endCursor,labels:[$label],states:OPEN){pageInfo{hasNextPage endCursor} nodes{number title createdAt timelineItems(last:1,itemTypes:[REOPENED_EVENT]){nodes{... on ReopenedEvent{createdAt}}}}}}}";

/**
 * The latest reopen time of an OPEN_ISSUES_QUERY issue node, or null when it
 * was never reopened (an empty event list). A missing list or an event without
 * a valid time is not "never reopened": it throws (fail closed).
 */
function latestReopen(node) {
  const times = node.timelineItems?.nodes?.map((e) => Date.parse(e?.createdAt));
  if (!times || times.some(Number.isNaN)) throw new Error(`cannot read the last reopen time of issue #${node.number}`);
  return times.length === 0 ? null : new Date(Math.max(...times)).toISOString();
}

/** The open LABEL issues of `repo` in planGate's shape. */
function openGateIssues(repo) {
  const [owner, name] = repo.split("/");
  const pages = ghJson(["api", "graphql", "--paginate", "--slurp", "-f", `query=${OPEN_ISSUES_QUERY}`, "-f", `owner=${owner}`, "-f", `name=${name}`, "-f", `label=${LABEL}`]);
  return pages.flatMap((p) => p.data.repository.issues.nodes).map((n) => ({ number: n.number, title: n.title, createdAt: n.createdAt, reopenedAt: latestReopen(n) }));
}

/**
 * Run the gate. Every read is fatal on error (fail closed). `io` is injectable
 * for tests: { openIssues(repo), prMeta(repo, pr), closingIssues(repo, pr) }.
 */
export function runGate({ repo, pr, event, headRef, maxAgeDays = GATE_MAX_AGE_DAYS, now = Date.now(), io = null }) {
  const x = io ?? {
    openIssues: openGateIssues,
    prMeta: (r, n) => {
      const p = ghJson(["api", `repos/${r}/pulls/${n}`]);
      return { body: p.body ?? "", authorLogin: p.user?.login, authorType: p.user?.type, headRepo: p.head?.repo?.full_name, headRef: p.head?.ref };
    },
    closingIssues,
  };
  let issues;
  try {
    issues = x.openIssues(repo);
  } catch (e) {
    throw new Error(`gate: cannot read the open ${LABEL} issues of ${repo}; failing closed: ${String(e?.stderr || e?.message || e)}`);
  }
  // Only a PR whose CI-supplied ref claims a Mergify batch needs the API read;
  // the claim itself is then authenticated from the API response.
  const meta = pr && MERGIFY_REF.test(String(headRef ?? "")) ? x.prMeta(repo, pr) : null;
  const exempt = gatePrNumbers({ repo, pr, event, headRef, meta }).flatMap((n) => x.closingIssues(repo, n));
  const plan = planGate({ issues, now, maxAgeDays, exempt });
  return { plan, report: gateReport(repo, plan, maxAgeDays) };
}

/**
 * Parse the --enforce switch. Only the exact string "true" enforces; unset or
 * empty (an unset repo variable) is report-only; anything else is rejected so a
 * typo never silently disables an intended enforcement.
 */
export function parseEnforce(v) {
  if (v === undefined || v === null || v === "" || v === "false") return false;
  if (v === "true") return true;
  throw new Error(`gate: --enforce must be "true" or "false", got ${JSON.stringify(v)}`);
}

/**
 * Pure outcome of a gate run. `error` is a failure to evaluate (e.g. the issue
 * list is unreadable). Enforced: an error or an overdue issue fails (exit 1,
 * ::error::). Report-only: the same findings become ::warning:: annotations and
 * the summary, and the exit code is 0.
 * Returns { exitCode, annotations: [string], summary: string }.
 */
export function gateOutcome({ repo, plan = null, report = "", error = null, enforce = false, maxAgeDays = GATE_MAX_AGE_DAYS }) {
  const level = enforce ? "error" : "warning";
  const mode = enforce ? "enforced" : "report-only (set the repo variable INTERMITTENT_GATE_ENFORCE=true to enforce)";
  const annotations = [];
  if (error) annotations.push(`::${level}::${String(error?.message ?? error)}`);
  else for (const d of plan.overdue) annotations.push(`::${level}::intermittent-test issue https://github.com/${repo}/issues/${d.number} ${d.reopenedAt ? `was last reopened more than ${maxAgeDays} days ago` : `is older than ${maxAgeDays} days`}: fix the test or the code, do not retry`);
  const failing = Boolean(error) || !plan.ok;
  const body = error ? `ERROR: ${String(error?.message ?? error)}` : report;
  const summary = `## intermittent-tests (age gate): ${mode}\n\n\`\`\`\n${body}\n\`\`\`\n`;
  return { exitCode: enforce && failing ? 1 : 0, annotations, summary };
}

export function parseArgs(argv) {
  const [cmd, ...rest] = argv;
  const opts = { cmd };
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === "--dry-run") opts.dryRun = true;
    else if (a.startsWith("--")) opts[a.slice(2).replace(/-(\w)/g, (_, c) => c.toUpperCase())] = rest[++i];
    else throw new Error(`unexpected argument ${a}`);
  }
  return opts;
}

function main(argv) {
  const o = parseArgs(argv);
  if (!o.repo) throw new Error("--repo OWNER/NAME is required");
  if (o.cmd === "run") {
    if (!o.runId) throw new Error("--run-id is required");
    const issues = trackedIssues(o.repo);
    const ledger = loadLedger(o.repo);
    processRun(o.repo, o.runId, { dryRun: o.dryRun, issues, ledger });
    // Drain: the per-repo concurrency group keeps only one pending watcher, so
    // a burst of failures (of ANY watched workflow) can cancel some. Each
    // watcher re-processes recent failed runs of every watched workflow (the
    // watcher itself is never watched); see drainRuns.
    if (o.drainDays) {
      const since = new Date(Date.now() - Number(o.drainDays) * 86400000).toISOString().slice(0, 10);
      const trigger = ghJson(["api", `repos/${o.repo}/actions/runs/${o.runId}`]).name;
      const workflows = drainWorkflows({ trigger, watchFile: o.watchFile && readFileSync(o.watchFile, "utf8"), list: o.workflows });
      const runs = workflows.flatMap((w) =>
        ghJson(["run", "list", "-R", o.repo, "--status", "failure", "--limit", "100", "--created", `>=${since}`, "--workflow", w, "--json", "databaseId,workflowName"]),
      );
      runs.sort((a, b) => b.databaseId - a.databaseId);
      const failed = drainRuns({ runs, triggerId: o.runId, workflows, process: (id) => processRun(o.repo, id, { dryRun: o.dryRun, issues, ledger }) });
      // Drained runs are best effort: a run that can never be processed
      // (expired logs, unfetchable compare) would otherwise fail every watcher
      // run for the whole window. Only the triggering run is fatal.
      if (failed.length) console.error(`::warning::drain: ${failed.length} run(s) could not be processed: ${failed.join(", ")}`);
    }
  } else if (o.cmd === "backfill") {
    if (!o.since) throw new Error("--since YYYY-MM-DD is required");
    const args = ["run", "list", "-R", o.repo, "--status", "failure", "--limit", "1000", "--created", `>=${o.since}`, "--json", "databaseId"];
    if (o.workflow) args.push("--workflow", o.workflow);
    const ids = ghJson(args).map((r) => r.databaseId).reverse();
    const issues = trackedIssues(o.repo);
    const ledger = loadLedger(o.repo);
    const failed = backfillRuns({ ids, process: (id) => processRun(o.repo, id, { dryRun: o.dryRun, issues, ledger }) });
    const out = backfillOutcome({ repo: o.repo, total: ids.length, failed });
    for (const a of out.annotations) console.error(a);
    if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, out.summary);
    process.exitCode = out.exitCode;
  } else if (o.cmd === "list") {
    const open = trackedIssues(o.repo).filter((i) => i.state === "OPEN");
    for (const i of open) console.log(`https://github.com/${o.repo}/issues/${i.number}\t${trackedName(i) ?? i.title}`);
  } else if (o.cmd === "gate") {
    const maxAgeDays = o.maxAgeDays === undefined ? GATE_MAX_AGE_DAYS : Number(o.maxAgeDays);
    const pr = o.pr ? Number(o.pr) : null;
    const enforce = parseEnforce(o.enforce);
    let result;
    try {
      result = runGate({ repo: o.repo, pr, event: o.event, headRef: o.headRef, maxAgeDays });
    } catch (e) {
      result = { error: e };
    }
    const out = gateOutcome({ repo: o.repo, ...result, enforce, maxAgeDays });
    if (result.report) console.log(result.report);
    for (const a of out.annotations) console.error(a);
    if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, out.summary);
    process.exitCode = out.exitCode;
  } else {
    throw new Error(`unknown command ${o.cmd} (run | backfill | list | gate)`);
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  try {
    main(process.argv.slice(2));
  } catch (e) {
    console.error(String(e?.stderr || e?.message || e));
    process.exit(1);
  }
}
