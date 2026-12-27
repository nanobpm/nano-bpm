// Guards the repo's TypeScript toolchain shape (issue #2458).
//
// - Every npm package is on ONE compiler major (TypeScript 7). Dependabot
//   proposes majors per directory; merging them piecemeal leaves the repo on two
//   compilers, so a package that drifts back fails here.
// - A package that needs the JavaScript compiler API (gone from `typescript` in
//   7) installs `@typescript/typescript6`. That package depends on
//   `"@typescript/old": "npm:typescript@^6"`, which npm hoists, and whose `tsc`
//   bin then wins `node_modules/.bin/tsc` over TypeScript 7's — silently
//   type-checking with 6. Such packages pin `@typescript/old` to TypeScript 7 at
//   the top level, which keeps the 6.x copy nested and `tsc` on 7. The alias is
//   a second TypeScript 7 whose bin still wins, so it must resolve to the SAME
//   version as `typescript`: a bump of `typescript` alone changes nothing `tsc`
//   runs (https://github.com/nanobpm/nano-bpm/pull/4261).
// - `@types/node` tracks the oldest Node runtime the package supports
//   (`engines.node`), not the newest types, so code cannot use APIs the
//   supported runtime lacks.
// - `scripts/ts6-api-hook.mjs` resolves `typescript` to the 6.x API package.

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const TS_MAJOR = 7;

const packages = execFileSync("git", ["ls-files", "*package.json"], { cwd: root, encoding: "utf8" })
  .split("\n")
  .filter((p) => p && !p.includes("node_modules/"))
  .map((p) => ({ path: p, dir: dirname(p), pkg: JSON.parse(readFileSync(join(root, p), "utf8")) }));

const deps = (pkg) => ({ ...pkg.dependencies, ...pkg.devDependencies });
const major = (range) => Number(/(\d+)/.exec(range)?.[1]);
const lock = (dir) => {
  const p = join(root, dir, "package-lock.json");
  return existsSync(p) ? JSON.parse(readFileSync(p, "utf8")) : null;
};

// A package is a TypeScript package if it depends on `typescript` OR any script
// invokes `tsc`: deleting the direct pin must fail the guard, not drop the
// package from it (and leave `tsc` resolving a transitive or global compiler).
const invokesTsc = (pkg) => Object.values(pkg.scripts ?? {}).some((s) => /(^|[\s;&|(])tsc(\s|$)/.test(s));
const tsPackages = packages.filter(({ pkg }) => deps(pkg).typescript || invokesTsc(pkg));

test("the guard sees the TypeScript packages", () => {
  // console + clients + spec-app + websites + tooling: a glob regression that
  // finds none would pass every check below vacuously.
  assert.ok(tsPackages.length >= 10, `only ${tsPackages.length} packages found`);
});

test("every package depends on TypeScript 7 and its lockfile resolves 7", () => {
  for (const { path, dir, pkg } of tsPackages) {
    assert.ok(deps(pkg).typescript, `${path}: runs tsc but does not pin typescript directly`);
    assert.equal(major(deps(pkg).typescript), TS_MAJOR, `${path}: typescript ${deps(pkg).typescript}`);
    // A missing lockfile leaves the compiler unpinned: fail, never skip.
    const l = lock(dir);
    assert.ok(l, `${dir}: missing package-lock.json`);
    const v = l.packages?.["node_modules/typescript"]?.version;
    assert.equal(major(v ?? ""), TS_MAJOR, `${dir}/package-lock.json: typescript ${v}`);
  }
});

test("an installed node_modules/.bin/tsc reports TypeScript 7", () => {
  // The lockfile cannot show which package's `tsc` bin npm linked. Where a
  // package is installed (CI runs this guard after `npm ci` in console and
  // engine-wasm/readmodel-types, the @typescript/typescript6 users), ask the
  // linked binary itself. Uninstalled packages are covered by the lockfile test.
  // An installed compiler (node_modules/typescript) MUST have a working shim:
  // a missing or broken one lets npm scripts fall back to a `tsc` on PATH.
  const win = process.platform === "win32";
  for (const { dir } of tsPackages) {
    if (!existsSync(join(root, dir, "node_modules", "typescript"))) continue;
    const bin = join(root, dir, "node_modules", ".bin", win ? "tsc.cmd" : "tsc");
    assert.ok(existsSync(bin), `${dir}: typescript installed but ${bin} is missing`);
    // Windows shims are batch files: run them through the shell as ONE command
    // string. Passing an args array with `shell: true` triggers Node's DEP0190.
    const opts = { cwd: join(root, dir), encoding: "utf8" };
    const r = win
      ? spawnSync(`"${bin}" --version`, { ...opts, shell: true })
      : spawnSync(bin, ["--version"], opts);
    assert.equal(r.status, 0, `${dir}: tsc --version failed: ${r.stderr}`);
    const v = /Version (\d+)/.exec(r.stdout)?.[1];
    assert.equal(Number(v), TS_MAJOR, `${dir}: linked tsc is ${r.stdout.trim()}`);
  }
});

test("packages using @typescript/typescript6 keep `tsc` on TypeScript 7", () => {
  for (const { path, dir, pkg } of packages) {
    if (!deps(pkg)["@typescript/typescript6"]) continue;
    const old = deps(pkg)["@typescript/old"];
    assert.ok(
      old && old.startsWith("npm:typescript@") && major(old.slice("npm:typescript@".length)) === TS_MAJOR,
      `${path}: pin "@typescript/old": "npm:typescript@^${TS_MAJOR}…" so the hoisted 6.x tsc cannot shadow tsc 7`,
    );
    const l = lock(dir);
    assert.ok(l, `${dir}: missing package-lock.json`);
    const hoisted = l.packages["node_modules/@typescript/old"]?.version;
    assert.equal(major(hoisted ?? ""), TS_MAJOR, `${dir}: hoisted @typescript/old is ${hoisted}`);
    // scripts/ installs only the API package and has no `typescript` to shadow.
    if (!deps(pkg).typescript) continue;
    assert.equal(
      hoisted,
      l.packages["node_modules/typescript"]?.version,
      `${dir}: @typescript/old and typescript resolve to different versions, and .bin/tsc runs @typescript/old; bump both together`,
    );
  }
});

// Node major bundled (via Electron) with a VS Code minor version. VS Code
// extensions declare their runtime as `engines.vscode`, so their oldest Node is
// the one shipped by the minimum supported VS Code. Extend when bumping it.
const VSCODE_NODE_MAJOR = { "1.85": 18 };
const nodeFloor = (path, pkg) => {
  if (pkg.engines?.node) return major(pkg.engines.node);
  const vscode = pkg.engines?.vscode;
  if (!vscode) return null;
  const minor = /(\d+\.\d+)/.exec(vscode)?.[1];
  const node = VSCODE_NODE_MAJOR[minor];
  assert.ok(node, `${path}: no Node major mapped for engines.vscode ${vscode}; add it to VSCODE_NODE_MAJOR`);
  return node;
};

test("@types/node tracks the oldest supported Node runtime", () => {
  let vscodeChecked = 0;
  for (const { path, pkg } of packages) {
    const types = deps(pkg)["@types/node"];
    if (!types) continue;
    const floor = nodeFloor(path, pkg);
    if (floor === null) continue;
    if (!pkg.engines?.node) vscodeChecked++;
    assert.equal(major(types), floor, `${path}: @types/node ${types} vs oldest supported Node ${floor}`);
  }
  // vscode-bpmn-debug declares engines.vscode: it must not drop out of the guard.
  assert.ok(vscodeChecked >= 1, "no engines.vscode package checked");
});

test("ts6-api-hook resolves `typescript` to @typescript/typescript6", () => {
  // From a directory without the compat package the redirect must fail loudly
  // naming it — never fall back to a TypeScript 7 `typescript`.
  const dir = mkdtempSync(join(tmpdir(), "ts6-hook-"));
  try {
    const r = spawnSync(
      process.execPath,
      ["--import", join(root, "scripts", "ts6-api-hook.mjs"), "--input-type=module", "-e", 'await import("typescript")'],
      { cwd: dir, encoding: "utf8" },
    );
    assert.notEqual(r.status, 0);
    assert.match(r.stderr, /Cannot find package '@typescript\/typescript6'/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// #2696: Dependabot proposed `@types/node` majors (25.x) for packages whose
// oldest supported Node is older, and the test above then failed on those PRs
// (the watcher filed it as intermittent). The bump itself is the defect: every
// Dependabot npm entry for a package pinning `@types/node` must ignore its
// semver-major updates, which move only with `engines.node` (by hand).
const dependabotEntries = (yml) =>
  yml
    .split(/\n(?=\s*-\s*package-ecosystem:)/)
    .slice(1)
    .map((block) => ({
      ecosystem: /package-ecosystem:\s*["']?([\w-]+)/.exec(block)?.[1],
      directory: /\bdirectory:\s*["']?([^"'\s]+)/.exec(block)?.[1]?.replace(/(.)\/$/, "$1"),
      block,
    }));
const ignoresTypesNodeMajor = (block) =>
  /-\s*dependency-name:\s*["']@types\/node["']\s*\n\s*update-types:\s*\[\s*["']version-update:semver-major["']\s*\]/.test(
    block,
  );

test("Dependabot never proposes an @types/node major", () => {
  const yml = readFileSync(join(root, ".github", "dependabot.yml"), "utf8");
  const npm = dependabotEntries(yml).filter((e) => e.ecosystem === "npm");
  let checked = 0;
  for (const { path, dir, pkg } of packages) {
    if (!deps(pkg)["@types/node"]) continue;
    const entry = npm.find((e) => e.directory === (dir === "." ? "/" : `/${dir}`));
    if (!entry) continue; // coverage itself is scripts/dependabot-coverage.test.mjs's job
    checked++;
    assert.ok(
      ignoresTypesNodeMajor(entry.block),
      `${path}: add an ignore for "@types/node" update-types ["version-update:semver-major"] to its dependabot.yml entry`,
    );
  }
  assert.ok(checked >= 1, "no @types/node package matched a dependabot npm entry");
});

test("the @types/node ignore matcher accepts the canonical form only", () => {
  const ok = '    ignore:\n      - dependency-name: "@types/node"\n        update-types: ["version-update:semver-major"]\n';
  assert.ok(ignoresTypesNodeMajor(ok));
  assert.ok(!ignoresTypesNodeMajor(ok.replace("semver-major", "semver-minor")));
  assert.ok(!ignoresTypesNodeMajor(ok.replace("@types/node", "@types/vscode")));
});
