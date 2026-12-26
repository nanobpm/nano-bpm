// Guards the pinned + verified install.sh mirror (#2289).
import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const script = join(here, "mirror-install-sh.sh");
const SHA = "a".repeat(40);
const BODY = "#!/bin/sh\necho hi\n";
const hex = (s) => createHash("sha256").update(s).digest("hex");

function setup(pinSha256, body = BODY) {
  const d = mkdtempSync(join(tmpdir(), "mirror-"));
  mkdirSync(join(d, "src", SHA), { recursive: true });
  writeFileSync(join(d, "src", SHA, "install.sh"), body);
  writeFileSync(join(d, "pin"), `# c\ncommit=${SHA}\nsha256=${pinSha256}\n`);
  mkdirSync(join(d, "out"));
  const run = (...args) => spawnSync("sh", [script, ...args], {
    encoding: "utf8",
    env: { ...process.env, INSTALL_SH_PIN: join(d, "pin"), INSTALL_SH_BASE_URL: `file://${join(d, "src")}` },
  });
  return { d, run };
}

test("committed pin is a full commit sha + sha256, never a branch", () => {
  const pin = readFileSync(join(here, "install-sh.pin"), "utf8");
  assert.match(pin, /^commit=[0-9a-f]{40}$/m);
  assert.match(pin, /^sha256=[0-9a-f]{64}$/m);
});

test("workflow mirrors through the pinned script, not a branch URL", () => {
  // The site build lives in one composite action (#2592), shared by pages.yml
  // and ci.yml's PR gate; the mirror step must be there, and no workflow that
  // runs it may fetch install.sh from a branch URL.
  const action = readFileSync(join(here, "..", ".github", "actions", "site-build", "action.yml"), "utf8");
  const wf = readFileSync(join(here, "..", ".github", "workflows", "pages.yml"), "utf8");
  assert.match(action, /website\/mirror-install-sh\.sh website\/_site/);
  assert.match(wf, /uses: \.\/\.github\/actions\/site-build/);
  for (const src of [action, wf]) assert.doesNotMatch(src, /nano-workforce\/main\/install\.sh/);
});

test("matching checksum publishes install.sh and install.sh.sha256", () => {
  const { d, run } = setup(hex(BODY));
  const r = run(join(d, "out"));
  assert.equal(r.status, 0, r.stderr);
  assert.equal(readFileSync(join(d, "out", "install.sh"), "utf8"), BODY);
  assert.equal(readFileSync(join(d, "out", "install.sh.sha256"), "utf8"), `${hex(BODY)}  install.sh\n`);
});

test("mismatched checksum fails and publishes nothing", () => {
  const { d, run } = setup("0".repeat(64));
  const r = run(join(d, "out"));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /pin expects/);
  assert.throws(() => readFileSync(join(d, "out", "install.sh")));
});

test("--bump rewrites the pin to the fetched checksum", () => {
  const { d, run } = setup("0".repeat(64));
  const r = run("--bump", SHA);
  assert.equal(r.status, 0, r.stderr);
  assert.match(readFileSync(join(d, "pin"), "utf8"), new RegExp(`^sha256=${hex(BODY)}$`, "m"));
});

// Defect class: GNU-only `sed -i` in a tracked shell script. On macOS (BSD
// sed) `sed -i -e …` takes `-e` as the backup suffix and fails, so the script
// works in CI (Linux) and breaks on a maintainer's Mac. Write to a temp file
// and `mv` it instead.
test("no tracked shell script uses GNU-only `sed -i`", () => {
  const ls = spawnSync("git", ["ls-files", "*.sh", "**/*.sh"], { cwd: join(here, ".."), encoding: "utf8" });
  assert.equal(ls.status, 0, ls.stderr);
  const offenders = [];
  for (const f of ls.stdout.split("\n").filter(Boolean)) {
    const lines = readFileSync(join(here, "..", f), "utf8").split("\n");
    lines.forEach((l, i) => {
      if (/^\s*#/.test(l)) return;
      if (/\bsed\s+(-[a-zA-Z]*i\b|--in-place)/.test(l)) offenders.push(`${f}:${i + 1}: ${l.trim()}`);
    });
  }
  assert.deepEqual(offenders, [], `use a temp file + mv instead:\n${offenders.join("\n")}`);
});
