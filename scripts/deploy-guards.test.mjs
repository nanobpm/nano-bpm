// Guard (#2299): load-testing/scripts/deploy.sh stops and WIPES every node.
// Every precondition the nodes enforce at startup (cluster secret, an API token
// of >= 32 chars for the 0.0.0.0 listen) must be validated BEFORE that loop, so a
// bad invocation never wipes the cluster. `ssh` is stubbed on PATH and records
// each call; a rejected invocation must make no ssh call at all.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, existsSync, rmSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const deploy = join(root, 'load-testing', 'scripts', 'deploy.sh');

function run(env, args = ['default']) {
  const dir = mkdtempSync(join(tmpdir(), 'deploy-guard-'));
  try {
    const log = join(dir, 'ssh.log');
    const stub = join(dir, 'ssh');
    writeFileSync(stub, `#!/bin/sh\necho "$@" >> "${log}"\n`);
    chmodSync(stub, 0o755);
    const r = spawnSync('bash', [deploy, ...args], {
      env: { PATH: `${dir}:/usr/bin:/bin`, ...env },
      encoding: 'utf8',
    });
    return { status: r.status, stderr: r.stderr, sshCalled: existsSync(log) && readFileSync(log, 'utf8').length > 0 };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const SECRET = { NANO_CLUSTER_SECRET: 's'.repeat(40) };

test('missing cluster secret: exit 2, nothing wiped', () => {
  const r = run({ NANO_API_TOKEN: 't'.repeat(40) });
  assert.equal(r.status, 2);
  assert.equal(r.sshCalled, false);
});

test('missing API token: exit 2, nothing wiped', () => {
  const r = run({ ...SECRET });
  assert.equal(r.status, 2);
  assert.equal(r.sshCalled, false);
  assert.match(r.stderr, /nothing was stopped or wiped/);
});

test('short API token (31 chars): exit 2, nothing wiped, token not echoed', () => {
  const tok = 'x'.repeat(31);
  const r = run({ ...SECRET, NANO_API_TOKEN: tok });
  assert.equal(r.status, 2);
  assert.equal(r.sshCalled, false);
  assert.ok(!r.stderr.includes(tok));
});

test('API token with a single quote: exit 2, nothing wiped', () => {
  const r = run({ ...SECRET, NANO_API_TOKEN: "a'".repeat(20) });
  assert.equal(r.status, 2);
  assert.equal(r.sshCalled, false);
});

for (const [name, tok] of [
  ['leading-padded', ' '.repeat(31) + 'x'],
  ['trailing-padded', 'x' + ' '.repeat(31)],
  ['tab-padded', '\t'.repeat(31) + 'x'],
  ['newline-padded', 'x'.repeat(16) + '\n' + 'x'.repeat(16)],
]) {
  test(`API token with whitespace (${name}): exit 2, nothing wiped`, () => {
    const r = run({ ...SECRET, NANO_API_TOKEN: tok });
    assert.equal(r.status, 2);
    assert.equal(r.sshCalled, false);
    assert.match(r.stderr, /whitespace/);
  });
}

const OK = { ...SECRET, NANO_API_TOKEN: 't'.repeat(40) };

for (const mode of ['remote', 'tee']) {
  test(`exporter mode ${mode} without NANO_EXPORTER_SECRET: exit 2, nothing wiped`, () => {
    const r = run({ ...OK, NANO_EXP_MODE: mode, NANO_EXP_ENDPOINT: 'http://10.0.0.5:9700/ingest' });
    assert.equal(r.status, 2);
    assert.equal(r.sshCalled, false);
    assert.match(r.stderr, /NANO_EXPORTER_SECRET is required/);
  });
}

for (const bad of ["a'b", 'a"b', 'a$b', 'a`b', 'a\\b']) {
  test(`exporter secret with shell metacharacter ${JSON.stringify(bad)}: exit 2, nothing wiped`, () => {
    const r = run({ ...OK, NANO_EXP_MODE: 'remote', NANO_EXPORTER_SECRET: bad });
    assert.equal(r.status, 2);
    assert.equal(r.sshCalled, false);
  });
}

test('embedded launcher forwards the exporter secret into the systemd unit', () => {
  const src = readFileSync(join(root, 'load-testing', 'scripts', 'node-launch-verify.reference.sh'), 'utf8');
  assert.match(src, /--setenv=NANOBPMN_EXPORTER_SECRET="\$EXPORTER_SECRET"/);
  const dep = readFileSync(deploy, 'utf8');
  const lb64 = dep.match(/^LB64="([^"]*)"/m)[1];
  const embedded = Buffer.from(lb64, 'base64').toString('utf8');
  assert.equal(embedded, src.split('\n').slice(5).join('\n'));
});

// Every value interpolated into the remote ssh command line is validated in EVERY
// exporter mode, before the wipe (#2302 review): no shell metacharacters, no
// whitespace/control characters (unusable in an HTTP header), no blank secrets.
const SSH_BAD = ["a'b", 'a"b', 'a$(printf EXECUTED)b', 'a`id`b', 'a\\b'];
const HEADER_BAD = ['   ', 'ab\ncd', 'ab\rcd', 'ab\tcd', 'ab cd', 'ab\x01cd', 'ab\x7fcd',
  // Unicode controls / non-ASCII: Rust's char::is_control rejects U+0085, which a
  // locale-dependent [:cntrl:] misses under LC_ALL=C — allowlist printable ASCII.
  'ab\u0085cd', 'ab\u00a0cd', 'ab\u00e9cd'];
for (const locale of ['C', 'C.UTF-8']) {
  for (const bad of ['ab\u0085cd', 'ab\u00a0cd']) {
    test(`LC_ALL=${locale}: secret ${JSON.stringify(bad)} rejected, nothing wiped`, () => {
      for (const k of ['NANO_CLUSTER_SECRET', 'NANO_EXPORTER_SECRET']) {
        const r = run({ ...OK, NANO_EXP_MODE: 'remote', NANO_EXPORTER_SECRET: 'e'.repeat(40), LC_ALL: locale, [k]: bad });
        assert.equal(r.status, 2, k);
        assert.equal(r.sshCalled, false, k);
      }
    });
  }
}
for (const bad of ['\u0085', '\x7f', '\u00e9']) {
  test(`API token with ${JSON.stringify(bad)} rejected, nothing wiped`, () => {
    const r = run({ ...OK, NANO_API_TOKEN: 't'.repeat(40) + bad });
    assert.equal(r.status, 2);
    assert.equal(r.sshCalled, false);
  });
}
for (const mode of [undefined, 'sqlite', 'remote']) {
  const m = mode ? { NANO_EXP_MODE: mode } : {};
  for (const bad of [...SSH_BAD, ...HEADER_BAD]) {
    test(`mode ${mode ?? 'default'}: cluster secret ${JSON.stringify(bad)} rejected, nothing wiped`, () => {
      const r = run({ ...OK, ...m, NANO_EXPORTER_SECRET: 'e'.repeat(40), NANO_CLUSTER_SECRET: bad });
      assert.equal(r.status, 2);
      assert.equal(r.sshCalled, false);
    });
    test(`mode ${mode ?? 'default'}: exporter secret ${JSON.stringify(bad)} rejected, nothing wiped`, () => {
      const r = run({ ...OK, ...m, NANO_EXPORTER_SECRET: bad });
      assert.equal(r.status, 2);
      assert.equal(r.sshCalled, false);
    });
  }
  for (const bad of SSH_BAD) {
    test(`mode ${mode ?? 'default'}: exporter endpoint ${JSON.stringify(bad)} rejected, nothing wiped`, () => {
      const r = run({ ...OK, ...m, NANO_EXPORTER_SECRET: 'e'.repeat(40), NANO_EXP_ENDPOINT: bad });
      assert.equal(r.status, 2);
      assert.equal(r.sshCalled, false);
    });
  }
}

test('valid sqlite deployment passes the guards and reaches ssh', () => {
  const r = run({ ...OK, NANO_EXP_MODE: 'sqlite' });
  assert.equal(r.sshCalled, true, r.stderr);
});

// Positional args $1..$3 reach the remote command line too (#2302): validate them
// before the wipe.
for (const args of [
  ['default;id'], ['off$(id)'], ['12 34'], ['-5'], ['default', '1;id'],
  ['default', '10x'], ['default', '100', '`id`'], ['default', '100', '6 0'], ['5', '100', "6'"],
]) {
  test(`invalid positional args ${JSON.stringify(args)}: exit 2, nothing wiped`, () => {
    const r = run(OK, args);
    assert.equal(r.status, 2);
    assert.equal(r.sshCalled, false);
    assert.match(r.stderr, /nothing was stopped or wiped/);
  });
}
for (const args of [[], ['default'], ['off'], ['5000', '100', '600000']]) {
  test(`valid positional args ${JSON.stringify(args)} reach ssh`, () => {
    const r = run(OK, args);
    assert.equal(r.sshCalled, true);
  });
}
