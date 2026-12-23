import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { MAX_LINES, SLACK, countLines, verdict } from "./main-rs-line-ratchet.mjs";

test("counts lines like wc -l", () => {
  assert.equal(countLines(""), 0);
  assert.equal(countLines("a\n"), 1);
  assert.equal(countLines("a\nb\n"), 2);
  assert.equal(countLines("a\nb"), 1);
});

test("passes at or just under the ceiling", () => {
  assert.equal(verdict(100, 100, 10), null);
  assert.equal(verdict(90, 100, 10), null);
});

test("fails when main.rs grows past the ceiling", () => {
  assert.match(verdict(101, 100, 10), /over the ratchet ceiling of 100 \(\+1\)/);
});

test("fails when main.rs shrinks past the slack without lowering the ceiling", () => {
  assert.match(verdict(89, 100, 10), /Lower MAX_LINES .* to 89/);
});

test("the committed main.rs is within the ratchet", () => {
  const root = join(fileURLToPath(import.meta.url), "..", "..");
  const lines = countLines(readFileSync(join(root, "server/src/main.rs"), "utf8"));
  assert.equal(verdict(lines), null, `main.rs ${lines} lines, MAX_LINES ${MAX_LINES}, SLACK ${SLACK}`);
});
