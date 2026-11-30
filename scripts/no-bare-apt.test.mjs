// Guard (#1546): an Ubuntu apt mirror outage must not fail required CI jobs.
// A ~1h `Temporary failure resolving 'azure.archive.ubuntu.com'` failed every
// required Rust job at `apt-get install mold` before any code compiled. Native
// build tools come ONLY through the composite action .github/actions/build-tools
// (pinned, sha256-verified release downloads with retries; apt as a retried
// fallback). No workflow or other action may call apt/apt-get directly.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const ALLOWED = join('.github', 'actions', 'build-tools');

/** Non-comment lines invoking apt / apt-get, directly or hidden behind
 * Playwright's `--with-deps` / `install-deps` (which shell out to apt-get). */
export function bareApt(text) {
  return text
    .split('\n')
    .map((line, i) => ({ code: line.replace(/#.*$/, ''), n: i + 1 }))
    .filter(({ code }) => /\bapt(-get)?(\s+-{1,2}[\w-]+(=\S+)?(\s+(?!update\b|install\b|upgrade\b|dist-upgrade\b|full-upgrade\b)[^\s-]\S*)?)*\s+(update|install|upgrade|dist-upgrade|full-upgrade)\b/.test(code) || /\bplaywright\s+install(-deps\b|\b.*--with-deps\b)/.test(code))
    .map(({ n }) => `line ${n}`);
}

function walk(dir) {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

test('bareApt detects direct apt-get calls and ignores comments', () => {
  assert.deepEqual(bareApt('run: sudo apt-get update && sudo apt-get install -y mold'), ['line 1']);
  assert.deepEqual(bareApt('x\n  sudo apt install -y foo'), ['line 2']);
  // Global options before the subcommand must not hide the call.
  assert.deepEqual(bareApt('sudo apt-get -y install mold'), ['line 1']);
  assert.deepEqual(bareApt('sudo apt-get -o Acquire::Retries=5 install mold'), ['line 1']);
  assert.deepEqual(bareApt('sudo apt -qq update'), ['line 1']);
  assert.deepEqual(bareApt('sudo apt-get --quiet=2 -o A=b upgrade'), ['line 1']);
  // Playwright's system-dependency install is apt in disguise.
  assert.deepEqual(bareApt('run: npx playwright install --with-deps chromium'), ['line 1']);
  assert.deepEqual(bareApt('run: npx playwright install-deps'), ['line 1']);
  assert.deepEqual(bareApt('run: npx playwright install chromium'), []);
  assert.deepEqual(bareApt('# sudo apt-get install mold\nuses: ./.github/actions/build-tools'), []);
});

test('no workflow or action calls apt except .github/actions/build-tools', () => {
  const offenders = walk(join(root, '.github'))
    .filter((p) => /\.(ya?ml|sh)$/.test(p))
    .map((p) => relative(root, p))
    .filter((p) => !p.startsWith(ALLOWED))
    .flatMap((p) => bareApt(readFileSync(join(root, p), 'utf8')).map((l) => `${p} ${l}`));
  assert.deepEqual(offenders, []);
});

test('build-tools pins and verifies its release downloads', () => {
  const sh = readFileSync(join(root, ALLOWED, 'install.sh'), 'utf8');
  assert.match(sh, /MOLD_SHA256=[0-9a-f]{64}/);
  assert.match(sh, /BINARYEN_SHA256=[0-9a-f]{64}/);
  assert.match(sh, /sha256sum -c/);
  assert.match(sh, /Acquire::Retries/);
  assert.match(sh, /APT::Update::Error-Mode=any/);
  const yml = readFileSync(join(root, ALLOWED, 'action.yml'), 'utf8');
  assert.match(yml, /uses: actions\/cache@/, 'release archives must be cached (#1461)');
});

// #2086: a broken third-party repo preinstalled on the runner image
// (packages.microsoft.com: 403, "no longer signed") failed `apt-get update`
// under Error-Mode=any and killed a nightly Kani job before Kani ran. apt in
// build-tools must only see the distro archive sources.
test('every build-tools apt-get call is scoped to the distro sources', () => {
  const sh = readFileSync(join(root, ALLOWED, 'install.sh'), 'utf8');
  const calls = sh.split('\n').map((l) => l.replace(/#.*$/, '')).filter((l) => /\bapt-get\b/.test(l));
  assert.ok(calls.length > 0);
  for (const c of calls) assert.match(c, /"\$\{scope\[@\]\}"/, `unscoped apt-get: ${c.trim()}`);
  assert.match(sh, /Dir::Etc::SourceParts=/);
  // sources.list is read independently of SourceParts; it must be disabled too.
  assert.match(sh, /Dir::Etc::SourceList=\/dev\/null/);
});

test('apt-sources.sh keeps only the distro archive sources', async () => {
  const { mkdtempSync, writeFileSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { execFileSync } = await import('node:child_process');
  const tmp = mkdtempSync(join(tmpdir(), 'apt-sources-'));
  try {
    const parts = join(tmp, 'parts');
    const out = join(tmp, 'out');
    execFileSync('mkdir', ['-p', parts]);
    writeFileSync(join(parts, 'ubuntu.sources'), 'Types: deb\nURIs: mirror+file:/etc/apt/apt-mirrors.txt\n');
    writeFileSync(join(parts, 'microsoft-prod.list'), 'deb https://packages.microsoft.com/ubuntu/24.04/prod noble main\n');
    writeFileSync(join(parts, 'github_git-lfs.list'), 'deb https://packagecloud.io/github/git-lfs/ubuntu/ noble main\n');
    execFileSync(join(root, ALLOWED, 'apt-sources.sh'), [parts, out]);
    assert.deepEqual(readdirSync(out), ['ubuntu.sources']);
  } finally {
    rmSync(tmp, { recursive: true, force: true });
  }
});
