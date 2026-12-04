// fetch_installer (scripts/bootstrap-build-host.sh) runs inside $(...), where
// bash clears errexit: a failed download must fail the substitution and leave
// no partial temp file behind, never print a path the caller then executes (#2286).
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const src = readFileSync(join(root, 'scripts', 'bootstrap-build-host.sh'), 'utf8');
const fn = src.match(/^fetch_installer\(\) \{[\s\S]*?^\}$/m)[0];

function run(curlBody) {
  const dir = mkdtempSync(join(tmpdir(), 'fetch-installer-'));
  try {
    const bin = join(dir, 'bin');
    const tmp = join(dir, 'tmp');
    mkdirSync(bin);
    mkdirSync(tmp);
    writeFileSync(join(bin, 'curl'), `#!/usr/bin/env bash\n${curlBody}\n`);
    chmodSync(join(bin, 'curl'), 0o755);
    const script = `set -euo pipefail\n${fn}\nf=$(fetch_installer https://example.invalid/x)\necho "OK $f"\n`;
    const r = spawnSync('bash', ['-c', script], {
      env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, TMPDIR: tmp },
      encoding: 'utf8',
    });
    return { status: r.status, stdout: r.stdout, left: readdirSync(tmp) };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('a failed curl (after a partial write) fails the caller and removes the temp file', () => {
  const r = run('while [ "$1" != -o ]; do shift; done; echo partial > "$2"; exit 22');
  assert.notEqual(r.status, 0);
  assert.doesNotMatch(r.stdout, /OK/);
  assert.deepEqual(r.left, []);
});

test('a successful download prints the installer path', () => {
  const r = run('while [ "$1" != -o ]; do shift; done; echo ok > "$2"');
  assert.equal(r.status, 0);
  assert.match(r.stdout, /^OK \S+/);
});
