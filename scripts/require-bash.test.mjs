// Guard for #3847: scripts that use bash >= 4 features must source the
// shared version gate (scripts/lib-require-bash.sh), and no script may swallow
// a `shopt` failure (a silent fallback ran determinism-ci.sh WITHOUT
// inherit_errexit on bash 3.2).
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const lib = join(root, "scripts", "lib-require-bash.sh");

function walk(dir, out = []) {
  for (const name of readdirSync(dir)) {
    if (name === "node_modules") continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}

function isShell(path, text) {
  return path.endsWith(".sh") || /^#!.*\b(ba)?sh\b/.test(text);
}

const shellScripts = ["scripts", ".githooks", ".github/actions"]
  .flatMap((d) => walk(join(root, d)))
  .map((p) => ({ p, rel: relative(root, p), text: readFileSync(p, "utf8") }))
  .filter(({ p, text }) => isShell(p, text) && p !== lib);

const BASH4 = [
  /\binherit_errexit\b/,
  /\b(mapfile|readarray)\b/,
  /\b(declare|local|typeset)\s+-[a-zA-Z]*A/,
  /\$\{[A-Za-z_][A-Za-z0-9_]*(,,?|\^\^?)\}/,
  /\bcoproc\b/,
  /\|&/,
];
const code = (text) =>
  text
    .split("\n")
    .filter((l) => !/^\s*#/.test(l))
    .join("\n");
const SOURCES_GATE = /^\s*(\.|source)\s+.*lib-require-bash\.sh/m;

test("every bash>=4 script sources lib-require-bash.sh (and the scan is not vacuous)", () => {
  const users = shellScripts.filter(({ text }) => BASH4.some((re) => re.test(code(text))));
  const names = users.map((u) => u.rel);
  for (const must of ["scripts/determinism-ci.sh", "scripts/upgrade-harness.sh"]) {
    assert.ok(names.includes(must), `scan must see ${must}; saw ${names.join(", ")}`);
  }
  const missing = users.filter(({ text }) => !SOURCES_GATE.test(text)).map((u) => u.rel);
  assert.deepEqual(missing, [], "these scripts use bash >= 4 features without sourcing scripts/lib-require-bash.sh");
});

test("no script swallows a shopt failure", () => {
  const bad = shellScripts
    .filter(({ text }) => /^\s*shopt\b[^\n]*(\|\||2>\s*\/dev\/null)/m.test(text))
    .map((s) => s.rel);
  assert.deepEqual(bad, []);
});

// The lib ends by checking the RUNNING bash; drop that last call so these
// tests exercise the function with faked versions on any host bash.
const libLines = readFileSync(lib, "utf8").trimEnd().split("\n");
assert.equal(libLines.at(-1), "require_bash_version", "lib must end by running the check");
const libFn = libLines.slice(0, -1).join("\n");
const run = (snippet) =>
  spawnSync("bash", ["-c", `${libFn}\n${snippet}`], { encoding: "utf8" });

test("the gate rejects bash < 4.4 with a clear message and non-zero exit", () => {
  for (const [maj, min] of [[3, 2], [4, 3]]) {
    const r = run(`require_bash_version ${maj} ${min}; echo survived`);
    assert.notEqual(r.status, 0);
    assert.doesNotMatch(r.stdout, /survived/);
    assert.match(r.stderr, /needs bash >= 4\.4/);
    assert.match(r.stderr, /brew install bash/);
  }
});

test("the gate accepts bash >= 4.4", () => {
  for (const [maj, min] of [[4, 4], [5, 0]]) {
    const r = run(`require_bash_version ${maj} ${min}; echo ok`);
    assert.equal(r.status, 0, r.stderr);
    assert.match(r.stdout, /ok/);
  }
});
