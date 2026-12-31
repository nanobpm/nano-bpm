// Guard (#3927, #4526): the subscription-process-id upgrade note must say the
// change does not bump the cluster version, without naming a number (a later
// bump would make it stale), and say the envelope bit is never sent to a peer
// lacking the capability.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const page = readFileSync(join(root, 'docs', 'upgrading', 'subscription-process-id.md'), 'utf8')
  .replace(/\s+/g, ' ');

test('the note says the cluster version is not bumped, without naming a number', () => {
  assert.match(page, /does not bump the cluster version/);
  assert.doesNotMatch(page, /cluster version \d/i);
});

test('the note says the bit is never sent to a peer lacking the capability', () => {
  assert.match(page, /never sent to a peer lacking the capability/);
  assert.match(page, /required_features_for/);
});
