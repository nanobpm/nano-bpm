// Guard (#2437): a nightly Kani leg may only fail for a reason in its proof.
// Run 47273942662 filed `escalation_plan_total_and_sound` as `error no-result`
// although the proof never started: the leg's GNU-time install hung in
// `apt-get update` (archive.ubuntu.com stalled ~24 min) until the 25-minute
// job timeout cancelled it. The harness (~10 s) was blamed for a mirror stall.
// Defect class: a network/setup step on the proof path, and setup failures
// reported indistinguishably from proof failures. So:
//   1. the kani leg installs no distro packages (memguard.sh samples peak RSS
//      itself, so GNU time is optional), and
//   2. a leg whose proof step never ran records `setup-failed`, not
//      `no-result`, so the report never attributes it to a harness bound.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const wf = readFileSync(join(root, '.github/workflows/kani-nightly.yml'), 'utf8');

/** The text of the `kani:` matrix job (up to the next top-level job). */
function kaniJob(text) {
  const m = text.match(/\n  kani:\n([\s\S]*?)(?=\n  [a-z][\w-]*:\n)/);
  assert.ok(m, 'kani job not found in kani-nightly.yml');
  return m[1];
}

test('the kani leg installs no distro packages before the proof (#2437)', () => {
  const job = kaniJob(wf);
  assert.doesNotMatch(job, /build-tools/, 'kani leg must not use build-tools (apt) — memguard samples RSS');
  assert.doesNotMatch(job, /^\s*apt:/m, 'kani leg must not request apt packages');
});

test('a leg whose proof never ran is recorded as setup-failed (#2437)', () => {
  const job = kaniJob(wf);
  assert.match(job, /\n\s+id: proof\n/, 'the proof step needs id: proof');
  assert.match(job, /steps\.proof\.outcome/, 'Record outcome must read the proof step outcome');
});

// Behavioural guards: run the real classifier and report renderer.
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';

function record(env) {
  return execFileSync('bash', [join(root, 'formal/kani/record-outcome.sh')], {
    env: { PATH: process.env.PATH, HARNESS: 'h', ...env },
    encoding: 'utf8',
  }).trim();
}

test('the workflow delegates classification and the report body to the tested scripts', () => {
  assert.match(kaniJob(wf), /formal\/kani\/record-outcome\.sh/);
  assert.match(wf, /formal\/kani\/report-body\.sh/);
});

test('record-outcome classifies every leg outcome (#2437)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'kani-rec-'));
  try {
    const ff = join(dir, 'failure');
    assert.equal(record({ OUTCOME: 'success', PROOF_OUTCOME: 'success' }), 'pass');
    assert.equal(record({ OUTCOME: 'failure', PROOF_OUTCOME: 'skipped' }), 'error h setup-failed');
    assert.equal(record({ OUTCOME: 'cancelled', PROOF_OUTCOME: '' }), 'error h setup-failed');
    assert.equal(record({ OUTCOME: 'failure', PROOF_OUTCOME: 'failure', FAILURE_FILE: ff }), 'error h no-result');
    writeFileSync(ff, 'fail h oom\n');
    assert.equal(record({ OUTCOME: 'failure', PROOF_OUTCOME: 'failure', FAILURE_FILE: ff }), 'fail h oom');
    assert.equal(record({ OUTCOME: 'failure', PROOF_OUTCOME: 'skipped', FAILURE_FILE: ff }), 'fail h oom');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('report body does not blame the harness for a setup failure (#2437)', () => {
  const body = (detail) =>
    execFileSync('bash', [join(root, 'formal/kani/report-body.sh'), '<!-- m -->', 'h', 'error', detail, 'URL'], {
      encoding: 'utf8',
    });
  const setup = body('setup-failed');
  assert.match(setup, /proof never ran/);
  assert.doesNotMatch(setup, /Repro:|defect in its bound/);
  const proof = body('no-result');
  assert.match(proof, /Repro: `formal\/kani\/check\.sh h`/);
  assert.match(proof, /defect in its bound/);
});

// Toolchain setup inside check.sh (cargo install / cargo kani setup, and the
// Linux host prerequisites) runs in the proof step; a failure there must still
// be recorded as setup-failed, not fall through to `no-result` (#2437).
test('check.sh records setup-failed when toolchain setup fails (#2437)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'kani-setup-'));
  try {
    const bin = join(dir, 'bin');
    execFileSync('mkdir', ['-p', bin, join(dir, 'home')]);
    // A cargo that always fails: on Linux the install step fails; elsewhere
    // the Linux-prerequisite check fails first. Both are setup failures.
    writeFileSync(join(bin, 'cargo'), '#!/bin/sh\nexit 1\n', { mode: 0o755 });
    const ff = join(dir, 'failure');
    let rc = 0;
    try {
      execFileSync('bash', [join(root, 'formal/kani/check.sh'), 'escalation_plan_total_and_sound'], {
        env: { PATH: `${bin}:${process.env.PATH}`, HOME: join(dir, 'home'), KANI_FAILURE_FILE: ff },
        stdio: 'ignore',
      });
    } catch (e) {
      rc = e.status;
    }
    assert.notEqual(rc, 0, 'check.sh must fail when setup fails');
    assert.equal(readFileSync(ff, 'utf8').trim(), 'error escalation_plan_total_and_sound setup-failed');
    assert.equal(
      record({ OUTCOME: 'failure', PROOF_OUTCOME: 'failure', FAILURE_FILE: ff }),
      'error escalation_plan_total_and_sound setup-failed',
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
