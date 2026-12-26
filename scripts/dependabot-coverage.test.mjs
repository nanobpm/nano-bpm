// Every dependency manifest directory is covered by .github/dependabot.yml (#2686).
//
// Six npm lockfiles went stale with 80 open advisories and nobody noticed,
// because nothing proposed updates for them. This guard derives the set of
// directories Dependabot must watch from the tracked files themselves, so a new
// lockfile, pom.xml or composite action fails CI until dependabot.yml covers it
// (or it is listed in EXEMPT below with a reason).
//
// Run: node --test scripts/dependabot-coverage.test.mjs
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { test } from "node:test";

const root = new URL("..", import.meta.url);

// The file that puts a directory under each ecosystem.
const ECOSYSTEM_OF = [
  [/(^|\/)package-lock\.json$/, "npm"],
  [/(^|\/)Cargo\.lock$/, "cargo"],
  [/(^|\/)pom\.xml$/, "maven"],
  [/^\.github\/workflows\/[^/]+\.ya?ml$/, "github-actions"],
  [/^\.github\/actions\/[^/]+\/action\.ya?ml$/, "github-actions"],
];

// Directories Dependabot deliberately does not watch. Keep each reason honest:
// the dependency-audit workflow still audits these lockfiles.
const EXEMPT = new Map([
  // Path deps on the gitignored codegen crates (generated/, generated-console/)
  // that Dependabot cannot build; see the header of .github/dependabot.yml.
  ["cargo /server", "needs `make generate` codegen crates"],
  ["cargo /engine-wasm", "needs `make generate` codegen crates"],
  // A vendored, patched upstream crate: updated by re-vendoring, not by bumps.
  ["cargo /third_party/openraft-0.9.24", "vendored upstream source"],
]);

function dirOf(ecosystem, file) {
  if (ecosystem === "github-actions" && file.startsWith(".github/workflows/")) return "/";
  const i = file.lastIndexOf("/");
  return i === -1 ? "/" : `/${file.slice(0, i)}`;
}

export function requiredEntries(files) {
  const need = new Set();
  for (const file of files) {
    for (const [re, ecosystem] of ECOSYSTEM_OF) {
      if (re.test(file)) need.add(`${ecosystem} ${dirOf(ecosystem, file)}`);
    }
  }
  return need;
}

// Reads the `updates:` list of a dependabot.yml: each entry's
// package-ecosystem plus its `directory:` or `directories:` items. The file is
// a flat, hand-written list, so a line parser keeps this guard dependency-free.
export function coveredEntries(yml) {
  const covered = new Set();
  let ecosystem = null;
  let inDirectories = false;
  for (const raw of yml.split("\n")) {
    const line = raw.replace(/\s+#.*$/, "");
    let m;
    if ((m = line.match(/^\s*-\s*package-ecosystem:\s*["']?([\w-]+)["']?\s*$/))) {
      ecosystem = m[1];
      inDirectories = false;
    } else if ((m = line.match(/^\s*directory:\s*["']?([^"'\s]+)["']?\s*$/))) {
      covered.add(`${ecosystem} ${m[1].replace(/(.)\/$/, "$1")}`);
      inDirectories = false;
    } else if (/^\s*directories:\s*$/.test(line)) {
      inDirectories = true;
    } else if (inDirectories && (m = line.match(/^\s*-\s*["']?([^"'\s]+)["']?\s*$/))) {
      covered.add(`${ecosystem} ${m[1].replace(/(.)\/$/, "$1")}`);
    } else if (/^\s*[\w-]+:/.test(line)) {
      inDirectories = false;
    }
  }
  return covered;
}

const tracked = execFileSync("git", ["ls-files"], { cwd: root, encoding: "utf8" })
  .split("\n")
  .filter(Boolean);
const dependabot = readFileSync(new URL(".github/dependabot.yml", root), "utf8");

test("every lockfile, pom and workflow/action directory is in dependabot.yml", () => {
  const covered = coveredEntries(dependabot);
  const missing = [...requiredEntries(tracked)]
    .filter((e) => !covered.has(e) && !EXEMPT.has(e))
    .sort();
  assert.deepEqual(missing, [], `add these to .github/dependabot.yml: ${missing.join(", ")}`);
});

test("dependabot.yml names no directory that has nothing to update", () => {
  const need = requiredEntries(tracked);
  const stale = [...coveredEntries(dependabot)].filter((e) => !need.has(e)).sort();
  assert.deepEqual(stale, []);
});

test("every exemption still names a real directory, and is not also covered", () => {
  const need = requiredEntries(tracked);
  const covered = coveredEntries(dependabot);
  for (const e of EXEMPT.keys()) {
    assert.ok(need.has(e), `stale exemption: ${e}`);
    assert.ok(!covered.has(e), `exempt but covered: ${e}`);
  }
});

test("the parser reads directory and directories forms", () => {
  const yml = [
    "updates:",
    "  - package-ecosystem: npm",
    "    directory: /a/",
    "    schedule:",
    "      interval: weekly",
    "  - package-ecosystem: github-actions",
    "    directories:",
    "      - /",
    "      - \"/.github/actions/x\" # comment",
    "    schedule:",
    "      interval: weekly",
  ].join("\n");
  assert.deepEqual(
    [...coveredEntries(yml)].sort(),
    ["github-actions /", "github-actions /.github/actions/x", "npm /a"],
  );
});

test("a new lockfile directory is required", () => {
  const need = requiredEntries(["new/pkg/package-lock.json", ".github/workflows/ci.yml"]);
  assert.deepEqual([...need].sort(), ["github-actions /", "npm /new/pkg"]);
});
