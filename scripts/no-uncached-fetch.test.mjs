// Guard (#2184): a transient upstream download failure (GitHub Releases 403,
// Maven Central transfer error) must not fail a required CI job. Every tool
// fetch comes from a cache keyed on its pinned version, or has bounded retries:
//   * prebuilt cargo tools only through .github/actions/cargo-tool (cached on
//     tool@version, retried taiki-e/install-action on a miss) — never a direct
//     taiki-e/install-action, whose uncached fetch 403'd in the engine-core job;
//   * curl/wget only with --retry N + --retry-all-errors + --fail/-f (curl; without
//     --fail an HTTP 403 is a successful exit, never retried) / --tries=N + --retry-on-http-error (wget),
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

/** The text of every `cmd` invocation in line c: each from `cmd` to the next unquoted |, ;, & or ). */
function segments(c, cmd) {
  const out = [];
  const re = new RegExp(`(^|[\\s;&|(])${cmd}\\s+(-|https?:|["$])`, 'g');
  let m;
  while ((m = re.exec(c)) !== null) {
    let q = null;
    const start = m.index + m[1].length;
    let end = c.length;
    for (let i = start; i < c.length; i++) {
      const ch = c[i];
      if (q) { if (ch === q) q = null; }
      else if (ch === '"' || ch === "'") q = ch;
      else if (ch === '|' || ch === ';' || ch === '&' || ch === ')') { end = i; break; }
    }
    out.push(c.slice(start, end));
    re.lastIndex = Math.max(end, start + cmd.length);
  }
  return out;
}

/** Lines that download with curl/wget without bounded retries on all errors. */
export function unretriedFetch(text) {
  return code(text)
    .filter(({ c }) => {
      for (const cu of segments(c, 'curl')) if (!(/--retry[=\s]+0*[1-9]\d*\b/.test(cu) && /--retry-all-errors\b/.test(cu) && /\s(--fail(-with-body)?|-[a-zA-Z]*f[a-zA-Z]*)(?=\s|$)/.test(cu))) return true;
      for (const wg of segments(c, 'wget')) if (!(/(--tries[=\s]|\s-t\s*)0*[1-9]\d*\b/.test(wg) && /--retry-on-http-error[=\s]\S*(403|5\d\d)/.test(wg))) return true;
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

const indent = (l) => l.match(/^\s*/)[0].length;

/** The lines of the YAML step (list item) containing line i, bounded by its own indentation. */
function stepAt(lines, i) {
  let start = i;
  while (start > 0 && !/^\s*-\s/.test(lines[start])) start--;
  const base = indent(lines[start]);
  let end = start + 1;
  while (end < lines.length && (lines[end].trim() === '' || indent(lines[end]) > base)) end++;
  return lines.slice(start, end);
}

/** cargo-tool steps whose own `with.version` is not an exact x.y.z pin. */
export function unpinnedCargoTool(text) {
  const lines = text.split('\n').map((l) => l.replace(/(^|\s)#.*$/, ''));
  return lines.flatMap((l, i) => {
    if (!/uses:\s*\.\/\.github\/actions\/cargo-tool\b/.test(l)) return [];
    // A literal exact version, or wasm-pack-cache's version derived from the
    // Makefile's WASM_PACK_VERSION pin (its single source of truth, #2375).
    const pinned = stepAt(lines, i).some(
      (s) =>
        /^\s*version:\s*["']?\d+\.\d+\.\d+["']?\s*$/.test(s) ||
        /^\s*version:\s*\$\{\{ steps\.wasmpack\.outputs\.version \}\}\s*$/.test(s),
    );
    return pinned ? [] : [`line ${i + 1}`];
  });
}

/** Jobs that run mvn without their own setup-java `cache: maven`. */
export function uncachedMavenJobs(text) {
  const lines = text.split('\n').map((l) => l.replace(/(^|\s)#.*$/, ''));
  const jobsAt = lines.findIndex((l) => /^jobs:\s*$/.test(l));
  if (jobsAt < 0) return [];
  const jobs = [];
  for (let i = jobsAt + 1; i < lines.length; i++) {
    if (/^\S/.test(lines[i])) break;
    const m = lines[i].match(/^  ([\w-]+):\s*$/);
    if (m) jobs.push({ name: m[1], body: [] });
    else if (jobs.length) jobs[jobs.length - 1].body.push(lines[i]);
  }
  return jobs
    .filter(({ body }) => body.some((l) => /(^\s*|run:\s*|\$\(|[;&|]\s*)mvn\s/.test(l)))
    .filter(({ body }) => !body.some((l, i) => /uses:\s*actions\/setup-java@/.test(l) && stepAt(body, i).some((s) => /^\s*cache:\s*maven\s*$/.test(s))))
    .map(({ name }) => name);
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
  assert.deepEqual(unretriedFetch('curl --retry 5 --retry-all-errors https://x'), ['line 1'], 'without --fail a 403 exits 0 and is not retried');
  assert.deepEqual(unretriedFetch('curl -sSL --retry 5 --retry-all-errors https://x'), ['line 1']);
  assert.deepEqual(unretriedFetch('curl --fail --retry 5 --retry-all-errors https://x'), []);
  assert.deepEqual(unretriedFetch('curl --fail-with-body --retry 5 --retry-all-errors https://x'), []);
  assert.deepEqual(unretriedFetch('curl --fail-early --retry 5 --retry-all-errors https://x'), ['line 1'], '--fail-early is not HTTP-failure handling');
  assert.deepEqual(unretriedFetch('curl -sSf --retry 5 --retry-all-errors https://x'), []);
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 0 --retry-all-errors https://x -o y'), ['line 1'], '--retry 0 disables retries');
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 00 --retry-all-errors https://x'), ['line 1']);
  assert.deepEqual(unretriedFetch('x\n  wget https://x'), ['line 2']);
  assert.deepEqual(unretriedFetch('wget --tries=5 https://x'), ['line 1'], '--tries alone does not retry a 403');
  assert.deepEqual(unretriedFetch('wget --tries=0 --retry-on-http-error=403,500,502,503 https://x'), ['line 1'], 'tries=0 is unbounded');
  assert.deepEqual(unretriedFetch('wget --tries=5 --retry-on-http-error=403,500,502,503 https://x'), []);
  assert.deepEqual(unretriedFetch('# curl https://x is how not to do it'), []);
  assert.deepEqual(unretriedFetch('curl -sSL --retry 5 --retry-all-errors https://x | tar -xzf -'), ['line 1'], 'flags of a piped command do not count for curl');
  assert.deepEqual(unretriedFetch('curl -sSL https://x | tar -xzf - --retry 5 --retry-all-errors'), ['line 1']);
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 --retry-all-errors https://x | tar -xzf -'), []);
  assert.deepEqual(unretriedFetch('wget https://x && foo --tries=5 --retry-on-http-error=403'), ['line 1'], 'wget flags are scoped to its own segment');
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 --retry-all-errors -H "a|b" https://x'), [], 'quoted | does not end the segment');
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 --retry-all-errors https://x && curl -sSL https://y'), ['line 1'], 'a later curl on the same line is checked too');
  assert.deepEqual(unretriedFetch('wget --tries=5 --retry-on-http-error=403 https://x; wget https://y'), ['line 1'], 'a later wget on the same line is checked too');
  assert.deepEqual(unretriedFetch('curl -fsSL --retry 5 --retry-all-errors https://x && curl -fsSL --retry 3 --retry-all-errors https://y'), []);
});

test('directInstallAction flags taiki-e/install-action', () => {
  assert.deepEqual(directInstallAction('      - uses: taiki-e/install-action@nextest'), ['line 1']);
  assert.deepEqual(directInstallAction('x\n        uses: taiki-e/install-action@v2'), ['line 2']);
  assert.deepEqual(directInstallAction('      - uses: ./.github/actions/cargo-tool'), []);
});

test('unpinnedCargoTool checks only the step\'s own version', () => {
  const step = (v) => `      - uses: ./.github/actions/cargo-tool\n        with:\n          tool: a\n${v}`;
  assert.deepEqual(unpinnedCargoTool(step('          version: 1.2.3')), []);
  assert.deepEqual(unpinnedCargoTool(step('          version: 1.2')), ['line 1']);
  assert.deepEqual(unpinnedCargoTool(step('          version: 1.2.3-latest')), ['line 1']);
  assert.deepEqual(unpinnedCargoTool(step('          version: ${{ steps.wasmpack.outputs.version }}')), []);
  assert.deepEqual(unpinnedCargoTool(step('          version: ${{ inputs.v }}')), ['line 1']);
  assert.deepEqual(unpinnedCargoTool(`${step('')}\n${step('          version: 0.24.2')}`), ['line 1'], 'neighbour version must not count');
});

test('uncachedMavenJobs requires cache per Maven job', () => {
  const job = (n, cache) =>
    `  ${n}:\n    steps:\n      - uses: actions/setup-java@v4\n        with:\n          java-version: 21\n${cache ? '          cache: maven\n' : ''}      - run: mvn -B verify\n`;
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('a', true)}${job('b', true)}`), []);
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('a', true)}${job('b', false)}`), ['b']);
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
    for (const off of unpinnedCargoTool(readFileSync(join(root, p), 'utf8'))) {
      assert.fail(`${p} ${off}: cargo-tool needs its own exact pinned with.version`);
    }
  }
  const yml = readFileSync(join(root, CARGO_TOOL, 'action.yml'), 'utf8');
  assert.match(yml, /uses: actions\/cache@/);
  assert.match(yml, /key:.*inputs\.version/);
});

test('Maven jobs cache ~/.m2 and retry transfers', () => {
  for (const p of ciFiles().filter((f) => f.startsWith(join('.github', 'workflows')))) {
    assert.deepEqual(uncachedMavenJobs(readFileSync(join(root, p), 'utf8')), [], `${p}: every Maven job needs setup-java cache: maven`);
  }
  const cfg = readFileSync(join(root, 'clients', 'nano-bernd-jvm', '.mvn', 'maven.config'), 'utf8');
  assert.match(cfg, /maven\.wagon\.http\.retryHandler\.count=\d/);
  // Resolver 2.x (Maven 3.10+/4) reads aether.transport.*; 1.x reads aether.connector.*.
  for (const ns of ['connector', 'transport']) {
    assert.match(cfg, new RegExp(`aether\\.${ns}\\.http\\.retryHandler\\.count=0*[1-9]`));
    assert.match(cfg, new RegExp(`aether\\.${ns}\\.http\\.retryHandler\\.serviceUnavailable=.*403`));
  }
});
