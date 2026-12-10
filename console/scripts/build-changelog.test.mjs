import { test } from "node:test";
import assert from "node:assert/strict";
import {
  parseSubject,
  entryText,
  groupSubjects,
} from "./build-changelog.mjs";

test("parseSubject extracts type, scope and description", () => {
  assert.deepEqual(parseSubject("feat(console): add a panel"), {
    type: "feat",
    scope: "console",
    description: "add a panel",
  });
  assert.deepEqual(parseSubject("fix: guard a null"), {
    type: "fix",
    scope: null,
    description: "guard a null",
  });
});

test("parseSubject returns null for non-conventional subjects", () => {
  assert.equal(parseSubject("Merge branch main"), null);
  assert.equal(parseSubject("just some words"), null);
});

test("parseSubject strips trailing PR references", () => {
  assert.equal(
    parseSubject("feat(console): live consumers panel (#421)")?.description,
    "live consumers panel",
  );
});

test("parseSubject strips inline and multi parenthetical references", () => {
  assert.equal(
    parseSubject(
      "feat(console): register pack-contributed journeys (#414 Part C) (#455)",
    )?.description,
    "register pack-contributed journeys",
  );
  assert.equal(
    parseSubject("feat(console): terminal (prototype, #496)")?.description,
    "terminal",
  );
});

test("parseSubject strips bare inline references and a leading PR", () => {
  assert.equal(
    parseSubject("fix(server): PR #40 review — harden the guard")?.description,
    "review — harden the guard",
  );
  assert.equal(
    parseSubject("fix(varspill): recover the #287 regression")?.description,
    "recover the regression",
  );
});

test("entryText prefixes the scope and capitalizes", () => {
  assert.equal(
    entryText({ scope: "console", description: "add a panel" }),
    "console: Add a panel",
  );
  assert.equal(
    entryText({ scope: null, description: "guard a null" }),
    "Guard a null",
  );
});

test("groupSubjects buckets user-facing types in order and drops noise", () => {
  const groups = groupSubjects([
    "fix(a): b",
    "feat(c): d",
    "chore(e): f",
    "perf(g): h",
    "docs(i): j",
    "not a commit",
  ]);
  assert.deepEqual(
    groups.map((g) => g.type),
    ["feat", "fix", "perf"],
  );
  assert.deepEqual(groups[0].entries, ["c: D"]);
  assert.deepEqual(groups[1].entries, ["a: B"]);
});

test("groupSubjects returns [] when nothing is user-facing", () => {
  assert.deepEqual(groupSubjects(["chore: x", "docs: y", "test: z"]), []);
});

// ---------------------------------------------------------------------------
// Strict (release) vs soft (dev) mode — #2807. Runs the real script as a
// subprocess against throwaway git repos, so the shallow/tagless failure mode
// that shipped an empty "What's new" in every release is exercised end to end.
// ---------------------------------------------------------------------------
import { execFileSync, spawnSync } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, rmSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { strictPolicy, strictError } from "./build-changelog.mjs";

const SCRIPT = fileURLToPath(new URL("./build-changelog.mjs", import.meta.url));

/** A temp repo with the script at console/scripts/, optionally tagged. */
function fixtureRepo({ tags }) {
  const dir = mkdtempSync(join(tmpdir(), "changelog-"));
  // Distinct commit dates: lightweight tags sort by their commit's date.
  let date = "2026-01-01T00:00:00Z";
  const g = (...a) =>
    execFileSync("git", a, {
      cwd: dir,
      stdio: "ignore",
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "t",
        GIT_AUTHOR_EMAIL: "t@t",
        GIT_COMMITTER_NAME: "t",
        GIT_COMMITTER_EMAIL: "t@t",
        GIT_AUTHOR_DATE: date,
        GIT_COMMITTER_DATE: date,
      },
    });
  g("init", "-q");
  mkdirSync(join(dir, "console", "scripts"), { recursive: true });
  cpSync(SCRIPT, join(dir, "console", "scripts", "build-changelog.mjs"));
  g("commit", "-q", "--allow-empty", "-m", "feat: first thing");
  if (tags) g("tag", "v0.1.0");
  date = "2026-02-01T00:00:00Z";
  g("commit", "-q", "--allow-empty", "-m", "chore: maintenance only");
  if (tags) g("tag", "v0.2.0");
  return dir;
}

function run(dir, required) {
  const env = { ...process.env };
  delete env.NANO_CHANGELOG_REQUIRED;
  if (required !== undefined) env.NANO_CHANGELOG_REQUIRED = required;
  const res = spawnSync(process.execPath, ["console/scripts/build-changelog.mjs"], {
    cwd: dir,
    env,
    encoding: "utf8",
  });
  const out = join(dir, "console", "public", "changelog.json");
  let doc = null;
  try {
    doc = JSON.parse(readFileSync(out, "utf8"));
  } catch {
    /* not written */
  }
  return { status: res.status, stderr: res.stderr, doc };
}

test("soft mode: a tagless repo still writes an empty changelog and exits 0", () => {
  const dir = fixtureRepo({ tags: false });
  try {
    const r = run(dir);
    assert.equal(r.status, 0);
    assert.deepEqual(r.doc?.versions, []);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("strict mode: a tagless (shallow) repo fails and writes nothing", () => {
  const dir = fixtureRepo({ tags: false });
  try {
    for (const flag of ["1", "v0.2.0"]) {
      const r = run(dir, flag);
      assert.notEqual(r.status, 0, `flag ${flag} must fail`);
      assert.match(r.stderr, /no product v\* tags/);
      assert.equal(r.doc, null);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("strict mode: lists the version being released, even maintenance-only", () => {
  const dir = fixtureRepo({ tags: true });
  try {
    const r = run(dir, "v0.2.0");
    assert.equal(r.status, 0, r.stderr);
    const versions = r.doc.versions.map((v) => v.version);
    assert.deepEqual(versions, ["0.2.0", "0.1.0"]);
    // --check re-validates the built artifact under the same policy.
    const env = { ...process.env, NANO_CHANGELOG_REQUIRED: "v0.2.0" };
    const ok = spawnSync(
      process.execPath,
      ["console/scripts/build-changelog.mjs", "--check", "console/public/changelog.json"],
      { cwd: dir, env, encoding: "utf8" },
    );
    assert.equal(ok.status, 0, ok.stderr);
    // An unknown release tag fails rather than shipping a stale changelog.
    assert.notEqual(run(dir, "v9.9.9").status, 0);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("strict mode: an unreadable release history fails, unlike a maintenance-only one", () => {
  const dir = fixtureRepo({ tags: true });
  try {
    // A visible product tag whose history `git log` cannot read: the tagged
    // commit exists (so the tag lists) but its parent object is missing.
    const g = (...a) =>
      execFileSync("git", a, {
        cwd: dir,
        encoding: "utf8",
        env: { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@t", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@t", GIT_AUTHOR_DATE: "2026-03-01T00:00:00Z", GIT_COMMITTER_DATE: "2026-03-01T00:00:00Z" },
      }).trim();
    g("commit", "-q", "--allow-empty", "-m", "feat: lost parent");
    const lost = g("rev-parse", "HEAD");
    g("commit", "-q", "--allow-empty", "-m", "feat: tagged");
    g("tag", "v0.3.0");
    rmSync(join(dir, ".git", "objects", lost.slice(0, 2), lost.slice(2)));
    const r = run(dir, "v0.3.0");
    assert.notEqual(r.status, 0, "strict build must fail on unreadable history");
    assert.match(r.stderr, /git history could not be read/);
    assert.equal(r.doc, null);
    // --check against a hand-made artifact listing the version fails too.
    mkdirSync(join(dir, "console", "public"), { recursive: true });
    writeFileSync(
      join(dir, "console", "public", "changelog.json"),
      JSON.stringify({ versions: [{ version: "0.3.0", date: null, groups: [] }] }),
    );
    const chk = spawnSync(
      process.execPath,
      ["console/scripts/build-changelog.mjs", "--check", "console/public/changelog.json"],
      { cwd: dir, env: { ...process.env, NANO_CHANGELOG_REQUIRED: "v0.3.0" }, encoding: "utf8" },
    );
    assert.notEqual(chk.status, 0);
    assert.match(chk.stderr, /git history could not be read/);
    // Soft mode stays soft.
    assert.equal(run(dir).status, 0);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("strictPolicy parses the single NANO_CHANGELOG_REQUIRED signal", () => {
  assert.deepEqual(strictPolicy(undefined), { required: false, version: null });
  assert.deepEqual(strictPolicy("0"), { required: false, version: null });
  assert.deepEqual(strictPolicy("1"), { required: true, version: null });
  assert.deepEqual(strictPolicy("v1.2.3"), { required: true, version: "1.2.3" });
  assert.equal(strictError({ required: false }, [], []), null);
});
