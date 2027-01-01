#!/usr/bin/env node
// Every server test runs in exactly one `server (test)` shard (#4882). Usage:
//
//   node scripts/nextest-shards.mjs <dir>
//
// <dir> holds one `cargo nextest list --message-format json` output per shard,
// listed with the `--partition` the shard ran. Such a list names every test and
// marks the ones the shard does not run, so each file carries both the full
// list and the shard's own list. Exits 0 only when all files name the same full
// list and each non-ignored test in it is run by exactly one shard.
import { readdirSync, readFileSync, realpathSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

/** `{ full, own }`: every non-ignored test of a nextest list, and those it runs. */
export function shardLists(list) {
  const suites = list?.['rust-suites'];
  if (!suites || typeof suites !== 'object') throw new Error('not a nextest JSON test list');
  const full = new Set();
  const own = new Set();
  for (const [binary, suite] of Object.entries(suites)) {
    // A binary that was filtered out names no tests, so it cannot be compared.
    if (suite.status !== 'listed') throw new Error(`${binary} was not listed (${suite.status})`);
    for (const [name, { 'filter-match': match }] of Object.entries(suite.testcases)) {
      if (match.status !== 'matches' && match.reason === 'ignored') continue;
      full.add(`${binary} ${name}`);
      if (match.status === 'matches') own.add(`${binary} ${name}`);
    }
  }
  return { full, own };
}

/** Why the shards do not run every test exactly once; empty when they do. */
export function shardProblems(lists) {
  const shards = Object.entries(lists).map(([shard, list]) => ({ shard, ...shardLists(list) }));
  if (shards.length === 0) return ['no shard lists'];
  const all = new Set(shards.flatMap(({ full }) => [...full]));
  if (all.size === 0) return ['the full test list is empty'];
  const out = [];
  for (const test of all) {
    const unlisted = shards.filter(({ full }) => !full.has(test)).map(({ shard }) => shard);
    if (unlisted.length) out.push(`${test}: missing from the full list of ${unlisted.join(', ')}`);
    const runs = shards.filter(({ own }) => own.has(test)).map(({ shard }) => shard);
    if (runs.length === 0) out.push(`${test}: runs in no shard`);
    if (runs.length > 1) out.push(`${test}: runs in ${runs.join(', ')}`);
  }
  return out;
}

function main(dir) {
  const lists = Object.fromEntries(
    readdirSync(dir).sort().map((file) => [file, JSON.parse(readFileSync(join(dir, file), 'utf8'))]),
  );
  const problems = shardProblems(lists);
  for (const p of problems.slice(0, 50)) console.error(`nextest-shards: ${p}`);
  if (problems.length) {
    console.error(`nextest-shards: ${problems.length} problem(s)`);
    return 1;
  }
  for (const [shard, list] of Object.entries(lists)) {
    const { full, own } = shardLists(list);
    console.log(`nextest-shards: ${shard}: ${own.size} of ${full.size} tests`);
  }
  console.log('nextest-shards: every test runs in exactly one shard');
  return 0;
}

if (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  if (process.argv.length !== 3) {
    console.error('usage: nextest-shards.mjs <dir>');
    process.exit(2);
  }
  process.exit(main(process.argv[2]));
}
