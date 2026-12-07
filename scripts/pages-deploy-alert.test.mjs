// Regression coverage for pages.yml's deploy-failure alert (#2592): every
// branch of scripts/pages-deploy-alert.sh runs against a stubbed `gh`, and the
// alert job is pinned to run after a failed build/deploy.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const script = join(root, 'scripts/pages-deploy-alert.sh');

/** Run the alert with a fake gh whose `issue list` prints `openIssue`; return the gh calls. */
function run(result, openIssue) {
  const dir = mkdtempSync(join(tmpdir(), 'pages-alert-'));
  try {
    const log = join(dir, 'calls');
    writeFileSync(
      join(dir, 'gh'),
      `#!/usr/bin/env bash\nprintf '%s\\n' "$*" >> "${log}"\nif [ "$1 $2" = "issue list" ]; then printf '%s' "${openIssue}"; fi\n`,
    );
    chmodSync(join(dir, 'gh'), 0o755);
    execFileSync('bash', [script], {
      env: { ...process.env, PATH: `${dir}:${process.env.PATH}`, RESULT: result, RUN_URL: 'https://x/run/1' },
    });
    return existsSync(log) ? readFileSync(log, 'utf8').trim().split('\n') : [];
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const verbs = (calls) => calls.map((c) => c.split(' ').slice(0, 2).join(' '));

test('first failure creates the label and one tracking issue', () => {
  assert.deepEqual(verbs(run('failure', '')), ['issue list', 'label create', 'issue create']);
});

test('repeated failure comments on the open issue, never opens a second', () => {
  const calls = run('failure', '42');
  assert.deepEqual(verbs(calls), ['issue list', 'issue comment']);
  assert.match(calls[1], /^issue comment 42 /);
});

test('recovery closes the open issue', () => {
  const calls = run('success', '42');
  assert.deepEqual(verbs(calls), ['issue list', 'issue close']);
  assert.match(calls[1], /^issue close 42 /);
});

test('success with no open issue does nothing', () => {
  assert.deepEqual(verbs(run('success', '')), ['issue list']);
});

test('alert job runs after failed build/deploy jobs on main and calls the script', () => {
  const yml = readFileSync(join(root, '.github/workflows/pages.yml'), 'utf8');
  const job = yml.slice(yml.indexOf('\n  alert:'));
  assert.match(job, /needs:\s*\[build, deploy\]/);
  assert.match(job, /if:\s*\$\{\{\s*always\(\)\s*&&\s*github\.ref == 'refs\/heads\/main'\s*\}\}/);
  assert.match(job, /needs\.build\.result == 'success' && needs\.deploy\.result == 'success'/);
  assert.match(job, /run:\s*scripts\/pages-deploy-alert\.sh/);
  // Job-level permissions replace the workflow block: checkout needs contents: read.
  assert.match(job, /permissions:\s*\n\s+contents: read\s*\n\s+issues: write/);
});
