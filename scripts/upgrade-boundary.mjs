#!/usr/bin/env node
// Upgrade-boundary lookup for scripts/upgrade-harness.sh (#2132).
//
// The single source of truth is engine-core/examples/determinism/
// upgrade-boundaries.json (the same ledger nano-falcon-protocol/build.rs
// derives the cluster-join gate from). This module applies the join gate's own
// straddle rule (cluster_join.rs `straddled_boundary`: a boundary B separates
// versions L < H iff L < B <= H) so the harness never picks an old release a
// rolling upgrade to HEAD could not cross. No boundary list lives here.
//
// CLI:
//   node scripts/upgrade-boundary.mjs straddled OLD NEW [LEDGER]
//     exit 11: prints nothing; OLD -> NEW crosses no boundary
//     exit 10: prints the first straddled boundary version
//     exit 2: usage error; exit 3: any other error (missing/unparsable
//     ledger, malformed version). Callers must branch on the exact code and
//     fail closed on anything but 10/11 (#2132). Neither success code is a
//     default exit: 0 is what node exits with when the CLI block never runs
//     (e.g. isMain() false, or the module merely imported), and 1 is node's
//     uncaught-crash code, so neither a skipped CLI nor a crash can ever read
//     as "no boundary".
//   node scripts/upgrade-boundary.mjs head-version CARGO_VERSION [LEDGER]
//     prints max(CARGO_VERSION, highest ledger boundary): the release HEAD
//     ships as, counting boundaries recorded ahead of the release bump.

import { readFileSync, realpathSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { cmpRelease, parseRelease } from "./allowlist-version.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
export const LEDGER_PATH = resolve(root, "engine-core/examples/determinism/upgrade-boundaries.json");

/** Boundary versions recorded in a parsed ledger, ascending. */
export function boundaryVersions(ledger) {
  // Fail closed: a ledger without a `boundaries` array (e.g. `{}`) is
  // malformed, never "no boundaries" — mirrors the Rust reader's required field.
  if (!ledger || typeof ledger !== "object" || !Array.isArray(ledger.boundaries)) {
    throw new Error("malformed ledger: `boundaries` must be an array");
  }
  const out = [];
  for (const b of ledger.boundaries) {
    if (!b || typeof b !== "object" || typeof b.version !== "string") {
      throw new Error(`malformed boundary entry in ledger: ${JSON.stringify(b)}`);
    }
    const v = parseRelease(b.version);
    if (!v) throw new Error(`malformed boundary version in ledger: ${b.version}`);
    out.push(v);
  }
  return out.sort(cmpRelease);
}

/**
 * The first boundary `a` and `b` straddle (as "X.Y.Z"), or null. Mirrors
 * cluster_join.rs: low < boundary <= high, order-insensitive.
 */
export function straddledBoundary(ledger, a, b) {
  const pa = parseRelease(a);
  const pb = parseRelease(b);
  if (!pa || !pb) throw new Error(`not a release version: ${!pa ? a : b}`);
  const [low, high] = cmpRelease(pa, pb) <= 0 ? [pa, pb] : [pb, pa];
  for (const v of boundaryVersions(ledger)) {
    if (cmpRelease(low, v) < 0 && cmpRelease(v, high) <= 0) return v.join(".");
  }
  return null;
}

/**
 * The release HEAD actually ships as, for the upgrade harness (#2224). The
 * ledger records a boundary under the NEXT release's version as soon as the
 * breaking change merges, while server/Cargo.toml still names the last
 * release until the release PR bumps it. A boundary above the Cargo version is
 * therefore already in HEAD, so HEAD sits at the highest of the two: an old
 * release below that boundary cannot roll onto HEAD (mixed-binary replicas
 * diverge) and must take the quiesced all-nodes path instead.
 */
export function effectiveHeadVersion(ledger, cargoVersion) {
  const c = parseRelease(cargoVersion);
  if (!c) throw new Error(`not a release version: ${cargoVersion}`);
  let best = c;
  for (const v of boundaryVersions(ledger)) {
    if (cmpRelease(best, v) < 0) best = v;
  }
  return best.join(".");
}

// Compare real paths: import.meta.url is symlink-resolved but argv[1] is not
// (e.g. macOS /var -> /private/var), and a missed match would silently skip
// the CLI and exit 0, which callers reject as an error (never "no boundary").
const isMain = () => {
  try {
    return !!process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
};

if (isMain()) {
  const [cmd, oldV, newV, ledgerPath] = process.argv.slice(2);
  if (cmd === "head-version") {
    // head-version CARGO_VERSION [LEDGER]: prints the effective HEAD version,
    // exit 0. Callers must also reject empty output (a skipped CLI exits 0
    // silently); any error exits 3.
    if (!oldV) {
      console.error("usage: upgrade-boundary.mjs head-version CARGO_VERSION [LEDGER]");
      process.exit(2);
    }
    try {
      const ledger = JSON.parse(readFileSync(newV ?? LEDGER_PATH, "utf8"));
      console.log(effectiveHeadVersion(ledger, oldV));
    } catch (e) {
      console.error(`upgrade-boundary: ${e instanceof Error ? e.message : e}`);
      process.exit(3);
    }
    process.exit(0);
  }
  if (cmd !== "straddled" || !oldV || !newV) {
    console.error("usage: upgrade-boundary.mjs straddled OLD NEW [LEDGER]");
    process.exit(2);
  }
  let hit;
  try {
    const ledger = JSON.parse(readFileSync(ledgerPath ?? LEDGER_PATH, "utf8"));
    hit = straddledBoundary(ledger, oldV, newV);
  } catch (e) {
    console.error(`upgrade-boundary: ${e instanceof Error ? e.message : e}`);
    process.exit(3);
  }
  if (hit) {
    console.log(hit);
    process.exit(10);
  }
  process.exit(11);
}
