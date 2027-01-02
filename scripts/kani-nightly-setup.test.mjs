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
import { mkdirSync, mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { createRequire } from 'node:module';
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

// Guard (#2916): `cargo kani setup` downloads its bundle with one curl; a
// "Connection reset by peer" filed a harness as setup-failed. Network setup
// steps go through a bounded retry; the proof itself is never retried.
function netRetry(script) {
  return execFileSync('bash', ['-c', `source "${join(root, 'formal/kani/net-retry.sh')}"; ${script}`], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
}

test('net_retry recovers from transient failures and is bounded (#2916)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'kani-retry-'));
  try {
    const c = join(dir, 'count');
    const flaky = `n=$(cat "${c}" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "${c}"; [ $n -ge 3 ]`;
    assert.equal(netRetry(`net_retry 4 0 bash -c '${flaky}' && cat "${c}"`), '3');
    rmSync(c, { force: true });
    assert.equal(netRetry(`net_retry 2 0 bash -c '${flaky}' || echo gave-up; cat "${c}"`), 'gave-up\n2');
    assert.equal(netRetry(`NET_RETRY_BEFORE='echo x >> "${dir}/b"' net_retry 3 0 false; wc -l < "${dir}/b"`).trim(), '2');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('check.sh retries the kani install and bundle download, not the proof (#2916)', () => {
  const sh = readFileSync(join(root, 'formal/kani/check.sh'), 'utf8');
  assert.match(sh, /net_retry \d+ \d+ cargo install --locked kani-verifier/);
  assert.match(sh, /net_retry \d+ \d+ cargo kani setup/);
  // A failed version probe may leave a partial ~/.kani from an implicit setup: clear it.
  assert.match(sh, /cargo kani --version[^\n]*\n(?:\s*#[^\n]*\n)*\s*rm -rf "\$HOME\/\.kani"/);
  assert.equal((sh.match(/net_retry \d/g) || []).length, 2, 'only the two network setup steps may retry');
});

// Guard (#4228): a PR added a harness with no measured cost. The cost guard
// went red only in the non-required nightly preview, so the PR merged, and
// every nightly run then failed in the list job BEFORE deriving the harness
// list: no proof ran, and the report blamed a harness that does not exist
// (`harness-list-unavailable ... timeout-or-lost`). So:
//   1. the cost guard runs in a job that gates merges,
//   2. a guard violation never stops the nightly proofs, and
//   3. the report names what failed: the guard, the list, or a proof.
const { parse: parseYaml } = createRequire(import.meta.url)('yaml');
const nightly = parseYaml(wf);

test('the cost guard gates merges in a required CI job (#4228)', () => {
  const ci = parseYaml(readFileSync(join(root, '.github/workflows/ci.yml'), 'utf8'), { merge: true });
  const protocol = readFileSync(join(root, 'AGENTS.md'), 'utf8').match(/```merge-protocol\n([\s\S]*?)\n```/);
  assert.ok(protocol, 'merge-protocol block not found in AGENTS.md');
  const required = new Set(JSON.parse(protocol[1]).requiredChecks.map((c) => c.name));
  const jobs = Object.values(ci.jobs).filter((j) => j.steps?.some((s) => /formal\/kani\/cost-guard\.sh/.test(s.run ?? '')));
  assert.equal(jobs.length, 1, 'exactly one ci.yml job runs formal/kani/cost-guard.sh');
  const [job] = jobs;
  assert.ok(required.has(job.name), `${job.name} must be a required check`);
  const step = job.steps.find((s) => /formal\/kani\/cost-guard\.sh/.test(s.run ?? ''));
  assert.match(step.run, /formal\/kani\/cost-guard-selftest\.sh/);
  assert.ok(!step.if && !step['continue-on-error'], 'the guard step must be unconditional and blocking');
  // The shrink-only name check compares with the first parent (the base).
  assert.equal(step.env?.KANI_COST_BASE, 'HEAD^1');
  const checkout = job.steps.find((s) => s.uses?.startsWith('actions/checkout@'));
  const depth = checkout.with?.['fetch-depth'] ?? 1;
  assert.ok(depth === 0 || depth >= 2, 'HEAD^1 needs fetch-depth >= 2');
});

test('a cost-guard violation never withholds the nightly proofs (#4228)', () => {
  const { steps } = nightly.jobs.harnesses;
  const list = steps.findIndex((s) => s.id === 'list');
  const guard = steps.findIndex((s) => s.id === 'guard');
  assert.ok(list >= 0 && guard > list, 'the list must be derived before the guard can fail the job');
  assert.match(steps[guard].run, /formal\/kani\/cost-guard\.sh/);
  assert.equal(nightly.jobs.harnesses.outputs.guard, '${{ steps.guard.outcome }}');
  // Without an explicit status function, a failed `needs` job skips the matrix.
  assert.equal(nightly.jobs.kani.if, "${{ !cancelled() && needs.harnesses.outputs.list != '' }}");
});

function reportEntries(env, records = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'kani-report-'));
  try {
    for (const [h, rec] of Object.entries(records)) {
      mkdirSync(join(dir, `kani-outcome-${h}`));
      writeFileSync(join(dir, `kani-outcome-${h}`, 'record'), `${rec}\n`);
    }
    return execFileSync('bash', [join(root, 'formal/kani/report-entries.sh'), dir], {
      env: { PATH: process.env.PATH, ...env },
      encoding: 'utf8',
    }).split('\n').filter(Boolean);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('report-entries names the guard, the list or the harness that failed (#4228)', () => {
  const HARNESSES_JSON = '["a","b"]';
  const pass = { a: 'pass', b: 'pass' };
  assert.deepEqual(reportEntries({ HARNESSES_JSON, GUARD_OUTCOME: 'success' }, pass), []);
  assert.deepEqual(reportEntries({ HARNESSES_JSON, GUARD_OUTCOME: 'failure' }, pass), ['error cost-guard guard-failed']);
  assert.deepEqual(
    reportEntries({ HARNESSES_JSON, GUARD_OUTCOME: 'failure' }, { a: 'memory a over-60pct' }),
    ['error cost-guard guard-failed', 'memory a over-60pct', 'error b timeout-or-lost'],
  );
  // A guard that never finished passed nothing: fail closed, but as incomplete,
  // not as a violation.
  for (const GUARD_OUTCOME of ['cancelled', 'skipped', '']) {
    assert.deepEqual(reportEntries({ HARNESSES_JSON, GUARD_OUTCOME }, pass), ['error cost-guard guard-incomplete']);
  }
  assert.deepEqual(reportEntries({ HARNESSES_JSON }, pass), ['error cost-guard guard-incomplete']);
  assert.deepEqual(reportEntries({ HARNESSES_JSON: '', GUARD_OUTCOME: 'cancelled' }), [
    'error cost-guard guard-incomplete',
    'error harness-list list-unavailable',
  ]);
  // No list: fail closed, whatever stopped it (a skipped guard is no violation).
  for (const json of ['', '[]', 'not json']) {
    assert.deepEqual(reportEntries({ HARNESSES_JSON: json, GUARD_OUTCOME: 'skipped' }), [
      'error harness-list list-unavailable',
    ]);
  }
  // Partial records are completed, never dropped.
  assert.deepEqual(reportEntries({ HARNESSES_JSON: '["a"]', GUARD_OUTCOME: 'success' }, { a: 'error' }), ['error a unknown']);
});

test('the workflow report uses report-entries, and its body blames no harness for a list-job failure (#4228)', () => {
  const step = nightly.jobs.report.steps.find((s) => /report-entries\.sh/.test(s.run ?? ''));
  assert.ok(step, 'the report job must call formal/kani/report-entries.sh');
  assert.equal(step.env.GUARD_OUTCOME, '${{ needs.harnesses.outputs.guard }}');
  const body = (harness, detail) =>
    execFileSync('bash', [join(root, 'formal/kani/report-body.sh'), '<!-- m -->', harness, 'error', detail, 'URL'], {
      encoding: 'utf8',
    });
  const guard = body('cost-guard', 'guard-failed');
  assert.match(guard, /Repro: `formal\/kani\/cost-guard\.sh`/);
  // The step also self-tests, fetches the baseline and checks the grandfather
  // list, so its failure alone does not prove a missing or over-cap RSS.
  assert.match(guard, /diagnostic/);
  assert.doesNotMatch(guard, /a harness has no measured/);
  const incomplete = body('cost-guard', 'guard-incomplete');
  assert.match(incomplete, /did not finish/);
  assert.match(incomplete, /no cost violation was established/);
  const list = body('harness-list', 'list-unavailable');
  assert.match(list, /Repro: `formal\/kani\/check\.sh --list`/);
  assert.match(list, /No proof ran/);
  for (const b of [guard, incomplete, list]) {
    assert.ok(b.startsWith('<!-- m -->\n'));
    assert.doesNotMatch(b, /defect in its bound|check\.sh (cost-guard|harness-list)/);
  }
});

// `check.sh --compile` (#5279): the PR gate that builds every harness crate
// under Kani. It must visit each crate the harness map names, build without
// proving, and fail when any crate fails to build.
test('check.sh --compile builds every harness crate and fails on a broken one (#5279)', { skip: process.platform !== 'linux' }, () => {
  const dir = mkdtempSync(join(tmpdir(), 'kani-compile-'));
  try {
    const bin = join(dir, 'bin');
    const log = join(dir, 'log');
    mkdirSync(bin);
    mkdirSync(join(dir, '.kani'));
    writeFileSync(
      join(bin, 'cargo'),
      '#!/bin/sh\n[ "$2" = --version ] && { echo "cargo-kani $KANI_V"; exit 0; }\n' +
        'echo "${PWD#"$ROOT"/} $*" >> "$LOG"\ncase "$PWD" in *"$BROKEN") exit 1;; esac\n',
      { mode: 0o755 },
    );
    const script = readFileSync(join(root, 'formal/kani/check.sh'), 'utf8');
    const crates = [...new Set([...script.matchAll(/\becho (engine-core|server\/crates\/[\w-]+) ;;/g)].map((m) => m[1]))].sort();
    assert.ok(crates.length > 1);
    const run = (broken) => {
      writeFileSync(log, '');
      const env = {
        PATH: `${bin}:${process.env.PATH}`,
        HOME: dir,
        ROOT: root,
        LOG: log,
        BROKEN: broken,
        KANI_V: script.match(/^KANI_VERSION="(.*)"$/m)[1],
      };
      let rc = 0;
      try {
        execFileSync('bash', [join(root, 'formal/kani/check.sh'), '--compile'], { env, stdio: 'ignore' });
      } catch (e) {
        rc = e.status;
      }
      return { rc, built: readFileSync(log, 'utf8').trim().split('\n').sort() };
    };
    const built = crates.map((c) => `${c} kani --only-codegen`);
    assert.deepEqual(run('no-such-crate'), { rc: 0, built });
    // One broken crate fails the run but does not hide the others.
    for (const c of crates) assert.deepEqual(run(c), { rc: 1, built });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('ci.yml compiles the harness crates on PRs, and the merge gate needs it (#5279)', () => {
  const ci = readFileSync(join(root, '.github/workflows/ci.yml'), 'utf8');
  assert.match(ci, /\n  kani-compile:\n[\s\S]*?\n        run: formal\/kani\/check\.sh --compile\n/);
  assert.match(ci, /needs: \[changes, [^\]]*\bkani-compile\b/);
});
