// Guard (#3924): docs/upgrading.md is an index; each upgrade note is its own
// page under docs/upgrading/. Every page must be linked from the index, and
// every index link must resolve, so a note is never orphaned or dangling.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const index = readFileSync(join(root, 'docs', 'upgrading.md'), 'utf8');
const linked = new Set([...index.matchAll(/\]\(upgrading\/([^)#]+\.md)\)/g)].map((m) => m[1]));
const pages = readdirSync(join(root, 'docs', 'upgrading')).filter((f) => f.endsWith('.md'));

test('every docs/upgrading/ page is linked from docs/upgrading.md', () => {
  assert.deepEqual(pages.filter((p) => !linked.has(p)), []);
});

test('every docs/upgrading.md link resolves to a page', () => {
  assert.deepEqual([...linked].filter((p) => !existsSync(join(root, 'docs', 'upgrading', p))), []);
});
