// Tests for scripts/release-notes.mjs (#2520): the gateway release body is
// derived from docs/releases/v<version>.md plus the upgrade-boundary ledger.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, existsSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { execFileSync } from "node:child_process";
import {
  BOUNDARY_LINE_PREFIX,
  renderReleaseBody,
  stripDraft,
  boundaryEntries,
  isBreakingCommit,
  checkDraft,
  draftPath,
  checkRepoDraft,
} from "./release-notes.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const ledger = {
  boundaries: [
    { version: "9.8.6", entries: ["older (#1)"] },
    { version: "9.8.7", entries: ["alpha-divergence (#11)", "beta-divergence (#12)"] },
  ],
};
const draft = `# Nano BPM v9.8.7 — release notes (draft)

<!--
maintainer-only comment
-->

## Breaking changes / Upgrade notes

The gateway now listens on loopback.
`;

test("renders the draft (title + comment stripped) followed by every boundary line verbatim", () => {
  const body = renderReleaseBody({ version: "v9.8.7", draft, ledger });
  assert.match(body, /^## Breaking changes \/ Upgrade notes\n\nThe gateway now listens on loopback\./);
  assert.ok(!body.includes("release notes (draft)"));
  assert.ok(!body.includes("maintainer-only"));
  for (const e of ["alpha-divergence (#11)", "beta-divergence (#12)"]) {
    assert.ok(body.includes(`${BOUNDARY_LINE_PREFIX}${e}\n`), e);
  }
  assert.ok(!body.includes("older (#1)"), "only this version's boundaries");
  assert.ok(body.indexOf("loopback") < body.indexOf("UPGRADE BOUNDARY"));
});

test("without a draft the fallback is used, and boundaries are still appended", () => {
  const body = renderReleaseBody({ version: "9.8.7", draft: null, ledger, fallback: "Binaries." });
  assert.ok(body.startsWith("Binaries.\n\n## Upgrade boundaries"));
  assert.equal(renderReleaseBody({ version: "1.0.0", ledger, fallback: "x" }), "x\n");
});

test("boundary line prefix is the one determinism_corpus prints (no drift)", () => {
  const rs = readFileSync(join(root, "engine-core/examples/determinism_corpus.rs"), "utf8");
  const m = rs.match(/"(determinism_corpus: UPGRADE BOUNDARY[^"]*)\\\n\s*([^"]*)\{b\}"/);
  assert.ok(m, "eprintln format not found");
  assert.equal(m[1] + m[2], BOUNDARY_LINE_PREFIX);
});

test("the real v0.16.0 draft and ledger render with every boundary line", () => {
  const real = JSON.parse(readFileSync(join(root, "engine-core/examples/determinism/upgrade-boundaries.json"), "utf8"));
  const out = execFileSync("node", [join(root, "scripts/release-notes.mjs"), "body", "v0.16.0"], { encoding: "utf8" });
  assert.ok(out.startsWith("## Breaking changes / Upgrade notes"));
  const entries = boundaryEntries(real, "0.16.0");
  assert.ok(entries.length > 0);
  for (const e of entries) assert.ok(out.includes(`${BOUNDARY_LINE_PREFIX}${e}`), e);
});

test("breaking commits are detected by `!` or a BREAKING CHANGE footer", () => {
  assert.ok(isBreakingCommit("feat(server)!: loopback by default"));
  assert.ok(isBreakingCommit("fix: x\n\nBREAKING CHANGE: y"));
  assert.ok(!isBreakingCommit("feat: harmless!"));
  assert.ok(!isBreakingCommit("chore(release): v1"));
});

test("guard: a missing draft fails when boundaries or breaking commits exist", () => {
  assert.throws(() => checkDraft({ version: "9.8.7", ledger, commits: [], hasDraft: false }), /docs\/releases\/v9\.8\.7\.md is missing.*upgrade boundary/);
  assert.throws(() => checkDraft({ version: "1.0.0", ledger, commits: ["feat!: x"], hasDraft: false }), /breaking/);
  checkDraft({ version: "1.0.0", ledger, commits: ["feat: x"], hasDraft: false });
  checkDraft({ version: "9.8.7", ledger, commits: ["feat!: x"], hasDraft: true });
});

test("every ledger boundary version that has shipped since the guard has its draft", () => {
  // v0.16.0 is the first release cut under this rule (#2520).
  assert.equal(draftPath("v0.16.0"), "docs/releases/v0.16.0.md");
  assert.ok(existsSync(join(root, draftPath("0.16.0"))));
});

test("the publish workflow derives the release body from this script", () => {
  const wf = readFileSync(join(root, ".github/workflows/publish-release-notes.yml"), "utf8");
  assert.match(wf, /scripts\/release-notes\.mjs body/);
});

test("the publish workflow publishes an existing draft with the derived notes", () => {
  const wf = readFileSync(join(root, ".github/workflows/publish-release-notes.yml"), "utf8");
  // `gh release view` succeeds for drafts too: only a published release may be skipped.
  assert.match(wf, /--json isDraft/);
  assert.match(wf, /gh release edit[\s\S]*--notes "\$notes" --draft=false/);
});

test("release-tags guards the gateway train with the draft check", () => {
  const src = readFileSync(join(root, "scripts/release-tags.mjs"), "utf8");
  assert.match(src, /checkRepoDraft/);
});

test("guard: a local candidate tag at HEAD is not its own baseline (release-tags and standalone check)", () => {
  const dir = mkdtempSync(join(tmpdir(), "rn-"));
  try {
    const git = (...a) => execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", ...a], { cwd: dir, stdio: "pipe" });
    git("init", "-q");
    mkdirSync(join(dir, "engine-core/examples/determinism"), { recursive: true });
    writeFileSync(join(dir, "engine-core/examples/determinism/upgrade-boundaries.json"), JSON.stringify({ boundaries: [] }));
    git("add", "-A"); git("commit", "-qm", "chore: base"); git("tag", "v1.0.0");
    git("commit", "-q", "--allow-empty", "-m", "feat!: drop the old API");
    git("tag", "v1.1.0"); // the unpushed candidate, at HEAD
    // release-tags passes the tag; the standalone CLI may pass a bare version.
    assert.throws(() => checkRepoDraft("v1.1.0", { repoRoot: dir }), /breaking/);
    assert.throws(() => checkRepoDraft("1.1.0", { repoRoot: dir }), /breaking/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("guard: every `git describe --tags` counts only server release tags (#5162)", () => {
  // Package tags (nano-app-schema-npm-v0.12.0) share the history, so an
  // unfiltered describe reports whichever package was released last.
  const files = execFileSync("git", ["grep", "-lIw", "describe", "--", "*.rs", "*.mjs", "*.js", "*.ts", "*.sh", "*.py", "*.yml", "*Makefile", "*Dockerfile*", ":!third_party"], { cwd: root, encoding: "utf8" })
    .split("\n").filter((f) => f && !/\.test\.\w+$/.test(f));
  const calls = files.flatMap((f) =>
    // The command and the arguments that follow it, across line breaks.
    [...readFileSync(join(root, f), "utf8").matchAll(/\bdescribe["',\s]+--[\s\S]{0,200}/g)].map(([text]) => ({ f, text })));
  const found = calls.map((c) => c.f);
  for (const f of ["scripts/release-notes.mjs", "server/crates/nano-version-stamp/src/lib.rs"]) {
    assert.ok(found.includes(f), `the scan no longer sees the describe call in ${f}`);
  }
  for (const { f, text } of calls) {
    assert.match(text, /--match["',\s=]+v\[0-9\]\*/, `${f}: git describe without --match 'v[0-9]*'`);
  }
});
