// Regression coverage for the failure alerts of pages.yml (#2592) and
// parity-mutation-nightly.yml (#5296): every branch of scripts/failure-alert.sh
// runs against a stubbed `gh`, and each alert job is pinned to run after its
// workflow's failed jobs.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, rmSync, existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const script = join(root, 'scripts/failure-alert.sh');

/** Run the alert with a fake gh whose `issue list` prints `openIssue`; return the gh calls. */
function run(result, openIssue) {
  const dir = mkdtempSync(join(tmpdir(), 'failure-alert-'));
  try {
    const log = join(dir, 'calls');
    writeFileSync(
      join(dir, 'gh'),
      `#!/usr/bin/env bash\nprintf '%s\\n' "$*" >> "${log}"\nif [ "$1 $2" = "issue list" ]; then printf '%s' "${openIssue}"; fi\n`,
    );
    chmodSync(join(dir, 'gh'), 0o755);
    execFileSync('bash', [script], {
      env: {
        ...process.env, PATH: `${dir}:${process.env.PATH}`, RESULT: result, RUN_URL: 'https://x/run/1',
        LABEL: 'some-failure', SUBJECT: 'The deploy', IMPACT: 'Nothing ships.',
      },
    });
    return existsSync(log) ? readFileSync(log, 'utf8').trim().split('\n') : [];
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const verbs = (calls) => calls.map((c) => c.split(' ').slice(0, 2).join(' '));

test('first failure creates the label and one tracking issue', () => {
  const calls = run('failure', '');
  assert.deepEqual(verbs(calls), ['issue list', 'label create', 'issue create']);
  for (const c of calls) assert.match(c, /\bsome-failure\b/);
  assert.match(calls[2], /--title The deploy is failing --body The deploy failed: https:\/\/x\/run\/1\. Nothing ships\. /);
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

test('pages.yml: the alert job runs after failed build/deploy jobs on main and calls the script', () => {
  const yml = readFileSync(join(root, '.github/workflows/pages.yml'), 'utf8');
  const job = yml.slice(yml.indexOf('\n  alert:'));
  assert.match(job, /needs:\s*\[build, deploy\]/);
  assert.match(job, /if:\s*\$\{\{\s*always\(\)\s*&&\s*github\.ref == 'refs\/heads\/main'\s*\}\}/);
  assert.match(job, /needs\.build\.result == 'success' && needs\.deploy\.result == 'success'/);
  assert.match(job, /run:\s*scripts\/failure-alert\.sh/);
  // Job-level permissions replace the workflow block: checkout needs contents: read.
  assert.match(job, /permissions:\s*\n\s+contents: read\s*\n\s+issues: write/);
});

test('parity-mutation-nightly.yml: the alert job covers every suite job of a scheduled run', () => {
  const yml = readFileSync(join(root, '.github/workflows/parity-mutation-nightly.yml'), 'utf8');
  const jobs = [...yml.slice(yml.indexOf('\njobs:')).matchAll(/^ {2}([\w-]+):$/gm)].map((m) => m[1]);
  const suites = jobs.filter((j) => j !== 'alert');
  assert.ok(suites.length >= 2);
  const job = yml.slice(yml.indexOf('\n  alert:'));
  assert.deepEqual(/needs:\s*\[(.*)\]/.exec(job)[1].split(/,\s*/), suites);
  assert.match(job, /if:\s*\$\{\{\s*always\(\)\s*&&\s*github\.event_name == 'schedule'\s*\}\}/);
  for (const suite of suites) assert.ok(job.includes(`needs.${suite}.result == 'success'`), suite);
  assert.match(job, /run:\s*scripts\/failure-alert\.sh/);
  assert.match(job, /permissions:\s*\n\s+contents: read\s*\n\s+issues: write/);
});
