// #2860: two defects in the v0.20.0 "Publish c8ctl binaries" run.
//  1. verify-release-artifacts.sh listed jobs from EVERY attempt, so a re-run
//     expected the earlier attempt's skipped, never-expanded placeholder
//     `Build ${{ matrix.asset }}` and always failed.
//  2. The openapi-generator JAR download (release jobs run cold, #2286) gave up
//     on a Maven Central 429 instead of honouring Retry-After / another mirror.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, mkdirSync, writeFileSync, chmodSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

const job = (name, conclusion, run_attempt) => ({ name, conclusion, run_attempt });
const DEFAULT1 = [job('Prepare', 'failure', 1), job('Build ${{ matrix.asset }}', 'skipped', 1)];
const DEFAULT2 = [job('Prepare', 'success', 2), job('Build app-linux-x64', 'success', 2), job('Build app-darwin-arm64', 'success', 2)];

// Failed-jobs re-run: attempt 2 re-runs only the failed leg; the other leg succeeded in attempt 1.
const PARTIAL = [[job('Build app-linux-x64', 'success', 1), job('Build app-darwin-arm64', 'failure', 1)], [job('Build app-darwin-arm64', 'success', 2)]];
// Publish-only re-run: attempt 2 runs no Build job at all.
const PUBLISH_ONLY = [[job('Build app-linux-x64', 'success', 1), job('Build app-darwin-arm64', 'success', 1), job('Publish', 'failure', 1)], [job('Publish', 'success', 2)]];

/** A `gh` stub serving a 2-attempt run: `filter=all` returns both attempts, as the real API does. */
function ghStub(bin, [ATTEMPT1, ATTEMPT2] = [DEFAULT1, DEFAULT2]) {
  const fixture = join(bin, 'jobs');
  mkdirSync(fixture, { recursive: true });
  writeFileSync(join(fixture, 'all.json'), JSON.stringify({ jobs: [...ATTEMPT1, ...ATTEMPT2] }));
  writeFileSync(join(fixture, '1.json'), JSON.stringify({ jobs: ATTEMPT1 }));
  writeFileSync(join(fixture, '2.json'), JSON.stringify({ jobs: ATTEMPT2 }));
  writeFileSync(join(fixture, 'latest.json'), JSON.stringify({ jobs: ATTEMPT2 }));
  writeFileSync(
    join(bin, 'gh'),
    `#!/usr/bin/env bash
set -euo pipefail
url=""; filter="."
while [ $# -gt 0 ]; do
  case "$1" in
    api|--paginate) ;;
    --jq) shift; filter="$1" ;;
    *) url="$1" ;;
  esac
  shift
done
case "$url" in
  */attempts/1/jobs*) f=1 ;;
  */attempts/2/jobs*) f=2 ;;
  *filter=latest*) f=latest ;;
  *) f=all ;;
esac
jq -r "$filter" "${fixture}/$f.json"
`,
  );
  chmodSync(join(bin, 'gh'), 0o755);
}

function verify(files, attempts, extraArgs = []) {
  const tmp = mkdtempSync(join(tmpdir(), 'verify-artifacts-'));
  try {
    const bin = join(tmp, 'bin');
    ghStub(bin, attempts);
    const dist = join(tmp, 'dist');
    mkdirSync(dist);
    for (const f of files) writeFileSync(join(dist, f), 'x');
    return spawnSync('bash', [join(root, 'scripts', 'verify-release-artifacts.sh'), dist, ...extraArgs], {
      encoding: 'utf8',
      env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GITHUB_REPOSITORY: 'o/r', GITHUB_RUN_ID: '42', GITHUB_RUN_ATTEMPT: '2' },
    });
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

test('verify-release-artifacts passes a re-run whose earlier attempt left a skipped placeholder', () => {
  const r = verify(['app-darwin-arm64', 'app-linux-x64']);
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /verified 2 artifacts/);
});

test('verify-release-artifacts still fails when a platform is missing', () => {
  const r = verify(['app-linux-x64']);
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /do not match the build matrix/);
});

for (const [name, attempts] of [['failed-jobs', PARTIAL], ['publish-only', PUBLISH_ONLY]]) {
  test(`verify-release-artifacts counts Build legs from earlier attempts on a ${name} re-run`, () => {
    const ok = verify(['app-darwin-arm64', 'app-linux-x64'], attempts);
    assert.equal(ok.status, 0, ok.stderr);
    assert.notEqual(verify(['app-darwin-arm64'], attempts).status, 0, 'an earlier-attempt leg missing still fails');
  });
}

// Companion binaries (#4599): nano-exporter ships with every server leg, and
// its asset set is derived from the same Build legs.
test('verify-release-artifacts requires the companion asset of every leg', () => {
  const map = ['app-=exp-'];
  const all = ['app-darwin-arm64', 'app-linux-x64', 'exp-darwin-arm64', 'exp-linux-x64'];
  const ok = verify(all, undefined, map);
  assert.equal(ok.status, 0, ok.stderr);
  assert.match(ok.stdout, /verified 4 artifacts/);
  const missing = verify(all.filter((f) => f !== 'exp-linux-x64'), undefined, map);
  assert.notEqual(missing.status, 0, 'a missing companion fails');
  assert.match(missing.stderr, /do not match the build matrix/);
  assert.notEqual(verify(all, undefined, ['nope-=exp-']).status, 0, 'a mapping matching no leg fails');
  assert.notEqual(verify(all, undefined, ['app-']).status, 0, 'a malformed mapping fails');
});

/** Run ensure_openapi_generator_jar against a scripted `curl` (one response per call). */
function fetchJar(responses, { header = 'retry-after: ' } = {}) {
  const tmp = mkdtempSync(join(tmpdir(), 'openapi-jar-'));
  try {
    const bin = join(tmp, 'bin');
    mkdirSync(bin);
    const jar = 'fake-jar-bytes';
    const sha = createHash('sha256').update(jar).digest('hex');
    writeFileSync(join(tmp, 'responses'), responses.join('\n') + '\n');
    // curl stub: pops a response "<code> [retry-after|trunc]" (trunc: partial body, curl exit 28); writes headers (-D), body (-o), prints code (-w).
    writeFileSync(
      join(bin, 'curl'),
      `#!/usr/bin/env bash
hdr=""; out=""; url=""
while [ $# -gt 0 ]; do case "$1" in -D) shift; hdr="$1";; -o) shift; out="$1";; -w|--connect-timeout|--max-time) shift;; -*) ;; *) url="$1";; esac; shift; done
echo "$url" >> "${tmp}/calls"
line="$(head -n1 "${tmp}/responses")"; tail -n +2 "${tmp}/responses" > "${tmp}/responses.new" && mv "${tmp}/responses.new" "${tmp}/responses"
code="\${line%% *}"; ra="\${line#* }"; [ "$ra" = "$line" ] && ra=""
{ printf 'HTTP/2 %s\\r\\n' "$code"; [ -n "$ra" ] && [ "$ra" != trunc ] && printf '%s%s\\r\\n' "${header}" "$ra"; printf '\\r\\n'; } > "$hdr"
if [ "$ra" = trunc ]; then printf %s 'fake' > "$out"; printf %s "$code"; exit 28; fi
if [ "\${code:0:1}" = 2 ]; then printf %s '${jar}' > "$out"; else : > "$out"; fi
printf %s "$code"
[ "\${code:0:1}" = 2 ]
`,
    );
    writeFileSync(join(bin, 'sleep'), `#!/usr/bin/env bash\necho "$1" >> "${tmp}/sleeps"\n`);
    chmodSync(join(bin, 'curl'), 0o755);
    chmodSync(join(bin, 'sleep'), 0o755);
    const r = spawnSync(
      'bash',
      ['-c', `PROJECT_ROOT="${tmp}"; source "${root}/scripts/lib-openapi-generator.sh"; ensure_openapi_generator_jar; echo "JAR=$JAR"`],
      {
        encoding: 'utf8',
        env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, OPENAPI_GENERATOR_SHA256: sha },
      },
    );
    const read = (f) => {
      try { return readFileSync(join(tmp, f), 'utf8').trim().split('\n').filter(Boolean); } catch { return []; }
    };
    return { ...r, calls: read('calls'), sleeps: read('sleeps') };
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
}

test('a Maven Central 429 on every Central host falls through to the Google mirror', () => {
  const r = fetchJar(['429 30', '429 30', '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.calls[2], /maven-central\.storage-download\.googleapis\.com/);
  assert.deepEqual(r.sleeps, []);
});

test('a 429 on every mirror waits the Retry-After before the next round', () => {
  const r = fetchJar(['429 45', '429 45', '429 45', '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.sleeps, ['45']);
});

test('Retry-After is clamped and the fetch eventually gives up', () => {
  const r = fetchJar(Array(12).fill('429 99999'));
  assert.notEqual(r.status, 0);
  assert.equal(r.calls.length, 12);
  assert.deepEqual(r.sleeps, ['120', '120', '120']);
});

test('a leading-zero Retry-After is read as decimal, not invalid octal', () => {
  const r = fetchJar(['429 080', '429 090', '429 080', '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.sleeps, ['90']);
});

test('a 200 with a truncated transfer (curl exit nonzero) falls through to the next mirror', () => {
  const r = fetchJar(['200 trunc', '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.calls.length, 2);
  assert.match(r.calls[1], /repo\.maven\.apache\.org/);
});

test('an HTTP-date Retry-After is converted to a delay in seconds', () => {
  const when = new Date(Date.now() + 100_000).toUTCString();
  const r = fetchJar([`429 ${when}`, `429 ${when}`, `429 ${when}`, '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.sleeps.length, 1);
  const s = Number(r.sleeps[0]);
  assert.ok(s >= 90 && s <= 101, `slept ${s}`);
});

test('a far-future HTTP-date Retry-After is clamped', () => {
  const when = new Date(Date.now() + 86_400_000).toUTCString();
  const r = fetchJar([`429 ${when}`, `429 ${when}`, `429 ${when}`, '200']);
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.sleeps, ['120']);
});

// #2862: whitespace after the colon is optional (RFC 9110 §5.6.3) and the field name is case-insensitive.
for (const [header, value, want] of [
  ['Retry-After:', '120', '120'],
  ['retry-after: ', '50', '50'],
  ['RETRY-AFTER:\t', '70', '70'],
]) {
  test(`Retry-After header ${JSON.stringify(header + value)} is honoured`, () => {
    const r = fetchJar([`429 ${value}`, `429 ${value}`, `429 ${value}`, '200'], { header });
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(r.sleeps, [want]);
  });
}

test('an HTTP-date Retry-After with no space after the colon is honoured', () => {
  const when = new Date(Date.now() + 100_000).toUTCString();
  const r = fetchJar([`429 ${when}`, `429 ${when}`, `429 ${when}`, '200'], { header: 'Retry-After:' });
  assert.equal(r.status, 0, r.stderr);
  const s = Number(r.sleeps[0]);
  assert.ok(s >= 90 && s <= 101, `slept ${s}`);
});
