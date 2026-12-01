// Guard (#2184): a transient upstream download failure (GitHub Releases 403,
// Maven Central transfer error) must not fail a required CI job. Every tool
// fetch comes from a cache keyed on its pinned version, or has bounded retries:
//   * prebuilt cargo tools only through .github/actions/cargo-tool (cached on
//     tool@version, retried taiki-e/install-action on a miss) — never a direct
//     taiki-e/install-action, whose uncached fetch 403'd in the engine-core job;
//   * curl/wget only with --retry N + --retry-all-errors (curl) / --tries (wget),
//     so a 403/5xx is retried rather than fatal;
//   * Maven jobs restore ~/.m2 (setup-java `cache: maven`) and the JVM client
//     configures resolver retries in .mvn/maven.config.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const CARGO_TOOL = join('.github', 'actions', 'cargo-tool');

const code = (text) =>
  text.split('\n').map((line, i) => ({ c: line.replace(/(^|\s)#.*$/, ''), n: i + 1 }));

/** Lines that download with curl/wget without bounded retries on all errors. */
export function unretriedFetch(text) {
  return code(text)
    .filter(({ c }) => {
      if (/(^|[\s;&|(])curl\s+(-|https?:|["$])/.test(c)) return !(/--retry\s+\d/.test(c) && /--retry-all-errors\b/.test(c));
      if (/(^|[\s;&|(])wget\s+(-|https?:|["$])/.test(c)) return !/(--tries=\d|\s-t\s*\d)/.test(c);
      return false;
    })
    .map(({ n }) => `line ${n}`);
}

/** Direct taiki-e/install-action uses (must go through cargo-tool). */
export function directInstallAction(text) {
  return code(text)
    .filter(({ c }) => /uses:\s*taiki-e\/install-action@/.test(c))
    .map(({ n }) => `line ${n}`);
}

function walk(dir) {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}
const ciFiles = () =>
  walk(join(root, '.github'))
    .filter((p) => /\.(ya?ml|sh)$/.test(p))
    .map((p) => relative(root, p));

test('unretriedFetch flags bare curl/wget and accepts retried ones', () => {
  assert.deepEqual(unretriedFetch('run: curl -fsSL https://x -o y'), ['line 1']);
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 https://x'), ['line 1'], '--retry alone does not retry a 403');
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 --retry-all-errors https://x'), []);
  assert.deepEqual(unretriedFetch('x\n  wget https://x'), ['line 2']);
  assert.deepEqual(unretriedFetch('wget --tries=5 https://x'), []);
  assert.deepEqual(unretriedFetch('# curl https://x is how not to do it'), []);
});

test('directInstallAction flags taiki-e/install-action', () => {
  assert.deepEqual(directInstallAction('      - uses: taiki-e/install-action@nextest'), ['line 1']);
  assert.deepEqual(directInstallAction('x\n        uses: taiki-e/install-action@v2'), ['line 2']);
  assert.deepEqual(directInstallAction('      - uses: ./.github/actions/cargo-tool'), []);
});

test('no workflow or action downloads with an unretried curl/wget', () => {
  const offenders = ciFiles().flatMap((p) =>
    unretriedFetch(readFileSync(join(root, p), 'utf8')).map((l) => `${p} ${l}`),
  );
  assert.deepEqual(offenders, []);
});

test('cargo tools are installed only through the cached cargo-tool action, pinned', () => {
  const files = ciFiles();
  const offenders = files
    .filter((p) => !p.startsWith(CARGO_TOOL))
    .flatMap((p) => directInstallAction(readFileSync(join(root, p), 'utf8')).map((l) => `${p} ${l}`));
  assert.deepEqual(offenders, []);
  for (const p of files) {
    const lines = readFileSync(join(root, p), 'utf8').split('\n');
    lines.forEach((l, i) => {
      if (!/uses:\s*\.\/\.github\/actions\/cargo-tool\b/.test(l)) return;
      const block = lines.slice(i + 1, i + 25).join('\n');
      assert.match(block, /version:\s*\d+\.\d+\.\d+/, `${p} line ${i + 1}: cargo-tool needs an exact pinned version`);
    });
  }
  const yml = readFileSync(join(root, CARGO_TOOL, 'action.yml'), 'utf8');
  assert.match(yml, /uses: actions\/cache@/);
  assert.match(yml, /key:.*inputs\.version/);
});

test('Maven jobs cache ~/.m2 and retry transfers', () => {
  for (const p of ciFiles().filter((f) => f.startsWith(join('.github', 'workflows')))) {
    const lines = readFileSync(join(root, p), 'utf8').split('\n').map((l) => l.replace(/(^|\s)#.*$/, ''));
    if (!lines.some((l) => /(^\s*|run:\s*|\$\()mvn\s/.test(l))) continue;
    const javaSteps = lines
      .map((l, i) => (/uses:\s*actions\/setup-java@/.test(l) ? lines.slice(i + 1, i + 8).join('\n') : null))
      .filter(Boolean);
    assert.ok(javaSteps.some((b) => /cache:\s*maven/.test(b)), `${p}: setup-java must set cache: maven`);
  }
  const cfg = readFileSync(join(root, 'clients', 'nano-bernd-jvm', '.mvn', 'maven.config'), 'utf8');
  assert.match(cfg, /maven\.wagon\.http\.retryHandler\.count=\d/);
  assert.match(cfg, /aether\.connector\.http\.retryHandler\.count=\d/);
  assert.match(cfg, /retryHandler\.serviceUnavailable=.*403/);
});
