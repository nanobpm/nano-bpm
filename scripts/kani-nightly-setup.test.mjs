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
  assert.match(job, /setup-failed/, 'Record outcome must classify setup failures');
});
