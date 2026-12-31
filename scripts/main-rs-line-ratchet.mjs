#!/usr/bin/env node
// `server/src/main.rs` line-count ratchet (#3380, ADR 0064).
//
// main.rs is the server's most-collided file: REST handlers are being moved
// out of it into `server/src/rest/<area>.rs`, one area per PR. This guard
// keeps it from regrowing: CI fails when main.rs has more lines than
// MAX_LINES. The ceiling only goes down. A PR that shrinks main.rs by more
// than SLACK lines (a handler move) must lower MAX_LINES to the new count in
// the same PR, so the freed lines cannot be refilled later.
//
// Usage: node scripts/main-rs-line-ratchet.mjs [repo-root]

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

/** The ceiling: main.rs's line count after the last move, plus a little room for
 * PRs already in the merge queue with it. Only lower it. */
export const MAX_LINES = 45485;

/** How far below the ceiling main.rs may drop before the ceiling must follow. */
export const SLACK = 250;

/** Lines in `text`, counted like `wc -l` (newline characters). */
export function countLines(text) {
  let n = 0;
  for (const ch of text) if (ch === "\n") n += 1;
  return n;
}

/**
 * The verdict for a main.rs of `lines` lines against `max` / `slack`:
 * `null` when it passes, else the failure message.
 */
export function verdict(lines, max = MAX_LINES, slack = SLACK) {
  if (lines > max) {
    return (
      `server/src/main.rs has ${lines} lines, over the ratchet ceiling of ${max} ` +
      `(+${lines - max}). Put new code in a module under server/src/ ` +
      `(REST handlers go in server/src/rest/<area>.rs), not in main.rs (#3380).`
    );
  }
  if (max - lines > slack) {
    return (
      `server/src/main.rs shrank to ${lines} lines, ${max - lines} below the ratchet ` +
      `ceiling of ${max}. Lower MAX_LINES in scripts/main-rs-line-ratchet.mjs ` +
      `to ${lines} so the freed lines cannot regrow (#3380).`
    );
  }
  return null;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const root = process.argv[2] ?? join(fileURLToPath(import.meta.url), "..", "..");
  const lines = countLines(readFileSync(join(root, "server/src/main.rs"), "utf8"));
  const failure = verdict(lines);
  if (failure) {
    console.error(`::error file=server/src/main.rs::${failure}`);
    process.exit(1);
  }
  console.log(`server/src/main.rs: ${lines} lines (ceiling ${MAX_LINES}).`);
}
