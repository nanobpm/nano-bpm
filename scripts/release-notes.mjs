#!/usr/bin/env node
// Derive the gateway `v*` GitHub release body (#2520) — never paste it.
//
// One source of truth per part of the body:
//   * the hand-written notes: docs/releases/v<version>.md (its `# ` title line
//     and HTML comments are stripped; the release has its own title);
//   * the upgrade boundaries: the append-only ledger
//     engine-core/examples/determinism/upgrade-boundaries.json. Every entry the
//     ledger records under <version> becomes one `UPGRADE BOUNDARY` line, in the
//     exact wording determinism_corpus prints (pinned by release-notes.test.mjs).
//
// The publish workflow (publish-processos-binaries.yml) creates the release with
// this body, and `make release-tags` refuses to tag a gateway version whose
// draft is missing while the ledger records boundaries for it or the commits
// since the last `v*` tag carry a breaking (`!`) change.
//
// CLI:
//   node scripts/release-notes.mjs body VERSION [FALLBACK]
//     prints the release body for VERSION (X.Y.Z or vX.Y.Z). FALLBACK is the
//     body used when no draft exists (boundary lines are still appended).
//   node scripts/release-notes.mjs check VERSION [SINCE_REF]
//     exit 1 if docs/releases/v<VERSION>.md is required but missing.
//     SINCE_REF (default: the latest v* tag) bounds the breaking-change scan.

import { existsSync, readFileSync, realpathSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { LEDGER_PATH } from "./upgrade-boundary.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");

/** Prefix of each boundary line; identical to determinism_corpus's eprintln. */
export const BOUNDARY_LINE_PREFIX =
  "determinism_corpus: UPGRADE BOUNDARY (no rolling upgrade across this release; call out in the release notes): ";

/** `v0.16.0` / `0.16.0` -> `0.16.0`. */
export function bareVersion(v) {
  const s = String(v ?? "").replace(/^v/, "");
  if (!/^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?$/.test(s)) throw new Error(`malformed version "${v}"`);
  return s;
}

/** Repo-relative path of the release-notes draft for a version. */
export function draftPath(version) {
  return `docs/releases/v${bareVersion(version)}.md`;
}

/** Boundary entries the ledger records under exactly this version. */
export function boundaryEntries(ledger, version) {
  if (!ledger || typeof ledger !== "object" || !Array.isArray(ledger.boundaries)) {
    throw new Error("malformed ledger: `boundaries` must be an array");
  }
  const v = bareVersion(version);
  const out = [];
  for (const b of ledger.boundaries) {
    if (b?.version !== v) continue;
    if (!Array.isArray(b.entries)) throw new Error(`malformed ledger: boundary ${v} has no entries array`);
    out.push(...b.entries);
  }
  return out;
}

/** Strip HTML comments and the leading `# ` title line from a draft. */
export function stripDraft(md) {
  const noComments = md.replace(/<!--[\s\S]*?-->/g, "");
  const lines = noComments.split("\n");
  let i = 0;
  while (i < lines.length && lines[i].trim() === "") i++;
  if (i < lines.length && /^#\s/.test(lines[i])) i++;
  return lines.slice(i).join("\n").replace(/\n{3,}/g, "\n\n").trim();
}

/** Render the release body: draft (or fallback) then the boundary section. */
export function renderReleaseBody({ version, draft = null, ledger, fallback = "" }) {
  const parts = [];
  const head = draft != null ? stripDraft(draft) : String(fallback).trim();
  if (head) parts.push(head);
  const entries = boundaryEntries(ledger, version);
  if (entries.length) {
    parts.push(
      [
        "## Upgrade boundaries",
        "",
        `v${bareVersion(version)} is a determinism upgrade boundary: do NOT roll it across a cluster. Generated from \`engine-core/examples/determinism/upgrade-boundaries.json\`:`,
        "",
        "```",
        ...entries.map((e) => `${BOUNDARY_LINE_PREFIX}${e}`),
        "```",
      ].join("\n"),
    );
  }
  return parts.join("\n\n") + "\n";
}

/** A conventional-commit breaking change: `type(scope)!:` or a BREAKING CHANGE footer. */
export function isBreakingCommit(message) {
  const [subject, ...body] = String(message).split("\n");
  return /^[A-Za-z]+(\([^)]*\))?!:/.test(subject) || body.some((l) => /^BREAKING[ -]CHANGE:/.test(l));
}

/**
 * Why the draft is required for this release, or null when it is not.
 * `commits` are full commit messages since the last release tag.
 */
export function draftRequiredReason({ version, ledger, commits }) {
  const entries = boundaryEntries(ledger, version);
  if (entries.length) return `the ledger records ${entries.length} upgrade boundary entr${entries.length === 1 ? "y" : "ies"} for ${bareVersion(version)}`;
  const breaking = commits.filter(isBreakingCommit);
  if (breaking.length) return `${breaking.length} breaking (!) commit(s) since the last release, e.g. "${breaking[0].split("\n")[0]}"`;
  return null;
}

/** Throw when the draft is required but `hasDraft` is false. */
export function checkDraft({ version, ledger, commits, hasDraft }) {
  const reason = draftRequiredReason({ version, ledger, commits });
  if (reason && !hasDraft) {
    throw new Error(
      `${draftPath(version)} is missing, but ${reason}. Write the release notes ("Breaking changes / Upgrade notes" first) before tagging — see RELEASE.md`,
    );
  }
}

/** Full messages of commits in `since..HEAD` (all of HEAD when since is null). */
export function commitsSince(since, cwd = root) {
  const range = since ? [`${since}..HEAD`] : ["HEAD"];
  const out = execFileSync("git", ["log", "--format=%B%x00", ...range], { cwd, encoding: "utf8" });
  return out.split("\0").map((s) => s.trim()).filter(Boolean);
}

/**
 * The latest `v*` release tag reachable from HEAD, or null. `exclude` is the
 * candidate being released: a local (unpushed) candidate tag at HEAD must not
 * become its own baseline, or the breaking-commit scan would be empty.
 */
export function latestReleaseTag(cwd = root, exclude = null) {
  const ex = exclude ? ["--exclude", exclude] : [];
  try {
    return execFileSync("git", ["describe", "--tags", "--abbrev=0", "--match", "v[0-9]*", ...ex, "HEAD"], {
      cwd, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"],
    }).trim() || null;
  } catch {
    return null;
  }
}

/** Check the draft against the repo at `repoRoot` (used by release-tags.mjs). */
export function checkRepoDraft(version, { repoRoot = root, since = latestReleaseTag(repoRoot, `v${bareVersion(version)}`) } = {}) {
  const ledger = JSON.parse(readFileSync(join(repoRoot, "engine-core/examples/determinism/upgrade-boundaries.json"), "utf8"));
  checkDraft({
    version,
    ledger,
    commits: commitsSince(since, repoRoot),
    hasDraft: existsSync(join(repoRoot, draftPath(version))),
  });
}

function isMain() {
  try {
    return !!process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
}

if (isMain()) {
  const [cmd, version, arg] = process.argv.slice(2);
  try {
    if (cmd === "body" && version) {
      const p = join(root, draftPath(version));
      const draft = existsSync(p) ? readFileSync(p, "utf8") : null;
      const ledger = JSON.parse(readFileSync(LEDGER_PATH, "utf8"));
      process.stdout.write(renderReleaseBody({ version, draft, ledger, fallback: arg ?? "" }));
    } else if (cmd === "check" && version) {
      checkRepoDraft(version, arg ? { since: arg } : {});
      console.log(`release-notes: ${draftPath(version)} OK`);
    } else {
      console.error("usage: release-notes.mjs body VERSION [FALLBACK] | check VERSION [SINCE_REF]");
      process.exit(2);
    }
  } catch (e) {
    console.error(`release-notes: ${e.message}`);
    process.exit(1);
  }
}
