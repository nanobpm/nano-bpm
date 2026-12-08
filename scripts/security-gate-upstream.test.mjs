// Guards the security-gate fork's provenance (#2673).
//
// scripts/security-gate-upstream.json is the single record of which
// camunda/sdk-infra commit our forked files came from. Every forked file's
// header must name exactly that commit and its upstream path, so the pin, the
// headers and the weekly drift check (security-gate-drift.mjs) cannot
// silently disagree.
//
// Run: node --test scripts/security-gate-upstream.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ISSUE_TITLE, MARKER, MAX_BODY, fileDrift, isNotFound, issueBody, plan, readPin } from './security-gate-drift.mjs';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const pin = readPin();

test('the pin is a full commit sha of camunda/sdk-infra and lists the three forked files', () => {
  assert.equal(pin.repo, 'camunda/sdk-infra');
  assert.match(pin.commit, /^[0-9a-f]{40}$/);
  assert.equal(pin.commit, '1a4d2e5be00d9abddff565b73c64ce954b60e246', 'bump this assertion together with the headers after porting upstream');
  assert.deepEqual(pin.files.map((f) => f.local).sort(), [
    '.github/workflows/security-gate.yml',
    'scripts/security-gate.mjs',
    'scripts/security-gate.test.mjs',
  ]);
});

test('every forked file starts with a provenance header naming the pinned commit and upstream path', () => {
  for (const f of pin.files) {
    const head = readFileSync(join(root, f.local), 'utf8').split('\n').slice(0, 15).join('\n');
    assert.match(head, new RegExp(`FORKED FROM ${pin.repo.replace('/', '\\/')} — ${f.upstream.replaceAll('.', '\\.')}`), f.local);
    assert.ok(head.includes(`https://github.com/${pin.repo}/blob/${pin.commit}/${f.upstream}`), `${f.local}: upstream URL`);
    assert.ok(head.includes(`commit:   ${pin.commit}`), `${f.local}: commit line`);
    assert.match(head, /Intentional changes from upstream:/, `${f.local}: change list`);
    // No other sdk-infra commit may appear anywhere in the file.
    const shas = readFileSync(join(root, f.local), 'utf8').match(/sdk-infra\/blob\/([0-9a-f]{7,40})/g) ?? [];
    for (const s of shas) assert.ok(s.endsWith(pin.commit), `${f.local}: stray upstream ref ${s}`);
  }
});

test('the gate loads its script from this checkout, never from sdk-infra', () => {
  const wf = readFileSync(join(root, '.github/workflows/security-gate.yml'), 'utf8')
    .split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');
  assert.doesNotMatch(wf, /repository:\s*camunda\/sdk-infra/);
  assert.doesNotMatch(wf, /vault|id-token/i);
  assert.match(wf, /node scripts\/security-gate\.mjs code-scanning/);
  assert.match(wf, /node scripts\/security-gate\.mjs evaluate/);
  assert.match(wf, /actions\/create-github-app-token@/);
  assert.match(wf, /permission-vulnerability-alerts:/);
  assert.match(wf, /permission-secret-scanning-alerts:/);
});

test('drift issue body: none when nothing changed, diff and compare link otherwise, bounded', () => {
  assert.equal(issueBody(pin, 'f'.repeat(40), []), null);
  const body = issueBody(pin, 'f'.repeat(40), [{ upstream: 'a.mjs', local: 'scripts/a.mjs', diff: '-x\n+y\n' }]);
  assert.ok(body.startsWith(MARKER));
  assert.match(body, /compare\/1a4d2e5be00d9abddff565b73c64ce954b60e246\.\.\.f{40}/);
  assert.match(body, /```diff\n-x\n\+y\n```/);
  const huge = issueBody(pin, 'f'.repeat(40), [{ upstream: 'a', local: 'b', diff: 'x'.repeat(200000) }]);
  assert.ok(huge.length < MAX_BODY + 200);
  assert.match(huge, /diff truncated/);
  assert.ok(ISSUE_TITLE.length > 0);
});

test('drift issue plan: one issue, created, updated, left alone or closed', () => {
  assert.deepEqual(plan(undefined, null), { action: 'none' });
  assert.deepEqual(plan(undefined, 'b'), { action: 'create' });
  assert.deepEqual(plan({ number: 7, body: 'a' }, 'b'), { action: 'update', number: 7 });
  assert.deepEqual(plan({ number: 7, body: 'b' }, 'b'), { action: 'none', number: 7 });
  assert.deepEqual(plan({ number: 7, body: 'a' }, null), { action: 'close', number: 7 });
});

test('drift: a file deleted or renamed upstream is reported, not fatal; other errors still throw', () => {
  const f = { upstream: 'a.mjs', local: 'b.mjs' };
  const diff = (a, b, label) => `${label}:${a}->${b}`;
  assert.equal(fileDrift(f, 'x', 'x', diff), null);
  assert.equal(fileDrift(f, 'x', 'y', diff).diff, 'a.mjs:x->y');
  const gone = fileDrift(f, 'x', null, diff);
  assert.equal(gone.deleted, true);
  assert.match(gone.diff, /deleted or renamed upstream\):x->$/);
  assert.throws(() => fileDrift(f, null, 'y', diff), /pinned commit/);
  assert.equal(isNotFound({ status: 1, stderr: 'gh: Not Found (HTTP 404)' }), true);
  for (const r of [{ status: 1, stderr: 'gh: Bad credentials (HTTP 401)' }, { status: 1, stderr: 'dial tcp: timeout' }, { status: 0, stdout: 'HTTP 404' }]) {
    assert.equal(isNotFound(r), false);
  }
});
