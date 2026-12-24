// Guard (#3927): the subscription-process-id upgrade note must state the
// cluster version the code actually ships (the highest CLUSTER_VERSION_*
// constant in nano-server-raft), and say the envelope bit is never sent to a
// peer lacking the capability.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const page = readFileSync(join(root, 'docs', 'upgrading', 'subscription-process-id.md'), 'utf8')
  .replace(/\s+/g, ' ');
const raft = readFileSync(
  join(root, 'server', 'crates', 'nano-server-raft', 'src', 'raft', 'command.rs'), 'utf8');
const versions = [...raft.matchAll(/pub const CLUSTER_VERSION_[A-Z0-9_]+: u32 = (\d+);/g)].map((m) => Number(m[1]));
if (versions.length === 0) throw new Error("no CLUSTER_VERSION_* constants found in raft/command.rs");
const current = Math.max(...versions);

test('the note names the current cluster version and no other', () => {
  const named = [...page.matchAll(/cluster version (\d+)/gi)].map((m) => Number(m[1]));
  assert.ok(named.length > 0, 'page names no cluster version');
  assert.deepEqual(named.filter((v) => v !== current), []);
  assert.match(page, /does not bump the cluster version/);
});

test('the note says the bit is never sent to a peer lacking the capability', () => {
  assert.match(page, /never sent to a peer lacking the capability/);
  assert.match(page, /required_features_for/);
});
