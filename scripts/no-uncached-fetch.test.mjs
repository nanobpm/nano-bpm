// Guard (#2184): a transient upstream download failure (GitHub Releases 403,
// Maven Central transfer error) must not fail a required CI job. Every tool
// fetch comes from a cache keyed on its pinned version, or has bounded retries:
//   * prebuilt cargo tools only through .github/actions/cargo-tool (cached on
//     tool@version, retried taiki-e/install-action on a miss) — never a direct
//     taiki-e/install-action, whose uncached fetch 403'd in the engine-core job;
//   * curl/wget only with --retry N + --retry-all-errors + --fail/-f (curl; without
//     --fail an HTTP 403 is a successful exit, never retried) / --tries=N + --retry-on-http-error (wget),
//     so a 403/5xx is retried rather than fatal;
//   * Maven jobs restore ~/.m2/repository with actions/cache/restore plus a
//     `restore-keys` fallback and save it even on failure, under a run-unique key
//     step (#2506) — setup-java `cache: maven` restores only an exact pom-hash
//     key and saves only on success, so a cold run hit Maven Central's 429
//     rate limit — and the JVM client configures resolver retries in
//     .mvn/maven.config.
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
    const pinned = stepAt(lines, i).some((s) => /^\s*version:\s*["']?\d+\.\d+\.\d+["']?\s*$/.test(s));
    return pinned ? [] : [`line ${i + 1}`];
  });
}

/**
 * Which job outcomes a save step's `if:` runs on. Fail closed: only a conjunction
 * (`&&`) of status checks `success()`, `failure()`, `always()`, `!cancelled()`
 * and other non-status terms is understood; a missing status check is GitHub's
 * implicit `success()`, and conjoined status checks intersect
 * (`success() && always()` runs on success only). `||`, a negated status check
 * other than `!cancelled()`, or any other status function covers nothing.
 */
export function saveCoverage(step) {
  const ifLine = step.find((l) => /^\s*(-\s*)?if:/.test(l));
  const cond = ifLine ? ifLine.replace(/^\s*(-\s*)?if:\s*/, '').replace(/^\$\{\{\s*|\s*\}\}\s*$/g, '').trim() : '';
  const none = { success: false, failure: false };
  // A block scalar, quoted or parenthesised condition is not parsed: fail closed
  // rather than read it as the implicit success() (a `failure()` hidden there
  // would otherwise count as a successful-run save).
  if (/\|\||^[|>"'(]/.test(cond)) return none;
  let cov = { success: true, failure: true };
  let status = false;
  for (const t of cond === '' ? [] : cond.split('&&').map((x) => x.trim())) {
    if (/^!\s*cancelled\(\)$/.test(t) || /^always\(\)$/.test(t)) status = true;
    else if (/^success\(\)$/.test(t)) { status = true; cov = { ...cov, failure: false }; }
    else if (/^failure\(\)$/.test(t)) { status = true; cov = { ...cov, success: false }; }
    else if (/\b(success|failure|always|cancelled)\s*\(/.test(t)) return none;
  }
  return status ? cov : { success: true, failure: false };
}

/**
 * Jobs that run mvn without a warm-able ~/.m2 cache (#2506): an
 * actions/cache/restore of ~/.m2/repository with `restore-keys`, and an
 * actions/cache/save of it that also runs on failure (`always()`/`failure()`).
 * A save that can run on failure must use a run-unique key (`github.run_id`):
 * cache keys are immutable, so a partial repository saved under the exact key
 * would be a permanent exact hit that never heals. Saves must come after the
 * last mvn step, so they capture its downloads and see its outcome.
 */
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
  const m2 = (step) => step.some((s) => /^\s*path:\s*~\/\.m2\/repository\s*$/.test(s));
  const steps = (body, re, from = 0, to = body.length) =>
    body.flatMap((l, i) => (re.test(l) && i >= from && i < to ? [stepAt(body, i)] : []));
  // restore-keys must carry at least one non-empty prefix: an empty inline value
  // or an empty block scalar is no fallback at all.
  // A key is non-empty once a trailing ` #` comment, a `- ` list marker and
  // surrounding quotes are removed.
  const keyText = (t) =>
    t
      .replace(/(^|\s)#.*$/, '')
      .trim()
      .replace(/^-\s*/, '')
      .replace(/^["']|["']$/g, '')
      .trim();
  // The non-empty restore-keys prefixes of a restore step (empty = no fallback).
  const fallbacks = (step) =>
    step.flatMap((l, i) => {
      const m = l.match(/^(\s*)restore-keys:\s*(.*?)\s*$/);
      if (!m) return [];
      const v = keyText(m[2]);
      if (v && !/^[|>][-+]?\d*$/.test(v)) return [v];
      const out = [];
      for (let j = i + 1; j < step.length; j++) {
        const n = step[j].match(/^(\s*)(\S.*)?$/);
        if (!n[2] || /^#/.test(n[2])) continue;
        if (n[1].length <= m[1].length) break;
        const k = keyText(n[2]);
        if (k) out.push(k);
      }
      return out;
    });
  const keyOf = (step) => {
    const k = step.map((l) => l.match(/^\s*key:\s*(.*?)\s*$/)).find(Boolean);
    return k ? keyText(k[1]) : '';
  };
  const stepId = (step) => {
    const k = step.map((l) => l.match(/^\s*(?:-\s*)?id:\s*([\w-]+)\s*$/)).find(Boolean);
    return k ? k[1] : null;
  };
  // A saved key is only useful if a later restore can retrieve it: it must be
  // the restore's exact key (or its cache-primary-key output) or start with
  // one of its restore-keys prefixes.
  const retrievable = (restore, key) => {
    if (!key) return false;
    if (key === keyOf(restore)) return true;
    const id = stepId(restore);
    if (id && key === `\${{ steps.${id}.outputs.cache-primary-key }}`) return true;
    return fallbacks(restore).some((p) => key.startsWith(p));
  };
  // A version probe (`mvn --version` / `-v` / `-version`) resolves nothing,
  // so it neither needs nor precedes a cache restore (#3109).
  const isMvn = (l) => /(^\s*|run:\s*|\$\(|[;&|]\s*)mvn\s+(?!\s|(?:--version|-v|-version)(?![\w-]))/.test(l);
  return jobs
    .filter(({ body }) => body.some(isMvn))
    .filter(({ body }) => {
      // Only restores before the first mvn step count: a later restore leaves
      // that mvn on a cold cache.
      const firstMvn = body.findIndex(isMvn);
      const restores = steps(body, /uses:\s*actions\/cache\/restore@/, 0, firstMvn).filter((s) => m2(s) && fallbacks(s).length > 0);
      // Only saves after the last mvn step count: an earlier save cannot hold
      // Maven's downloads or observe its failure.
      const lastMvn = body.reduce((acc, l, i) => (isMvn(l) ? i : acc), -1);
      const saves = steps(body, /uses:\s*actions\/cache\/save@/, lastMvn + 1)
        .filter(m2)
        .filter((s) => restores.some((r) => retrievable(r, keyOf(s))));
      // Run-unique only through a real `${{ github.run_id }}` expression in the
      // (comment-stripped) key; the literal text `github.run_id` is constant.
      const unique = (s) => /\$\{\{\s*github\.run_id\s*\}\}/.test(keyOf(s));
      const covers = saves.map(saveCoverage);
      const onSuccess = covers.some((c) => c.success);
      const onFailure = saves.filter((_, k) => covers[k].failure);
      return !(restores.length > 0 && onSuccess && onFailure.length > 0 && onFailure.every(unique));
    })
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
  assert.deepEqual(unpinnedCargoTool(`${step('')}\n${step('          version: 0.24.2')}`), ['line 1'], 'neighbour version must not count');
});

test('uncachedMavenJobs requires a fallback-restored, failure-saved ~/.m2 per Maven job', () => {
  const restore = (keys) =>
    `      - uses: actions/cache/restore@v4\n        with:\n          path: ~/.m2/repository\n          key: m2-x\n${keys ? '          restore-keys: m2-\n' : ''}`;
  const save = (cond, key = 'm2-x-partial-${{ github.run_id }}') =>
    `      - if: ${cond}\n        uses: actions/cache/save@v4\n        with:\n          path: ~/.m2/repository\n          key: ${key}\n`;
  const job = (n, body) => {
    const [pre, post] = body.split('@@');
    return `  ${n}:\n    steps:\n${pre}      - run: mvn -B verify\n${post ?? ''}`;
  };
  const good = restore(true) + '@@' + save('success()', 'm2-x') + save('failure()');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('a', good)}${job('b', good)}`), []);
  // A version probe before the restore (feeding its key) is not a Maven fetch (#3109).
  for (const probe of ['run: echo "v=$(mvn --version | head -1)"', 'run: mvn -v', 'run: mvn -version', 'run: mvn  --version', 'run: mvn \t-v'])
    assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('p', `      - ${probe}\n` + good)}`), [], probe);
  // ...but a real goal before the restore still is, and so is `-verify`-like text.
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('q', '      - run: mvn -B -v-x\n' + good)}`), ['q']);
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('r', '      - run: mvn -B validate\n' + good)}`), ['r']);
  // setup-java `cache: maven` alone is the #2506 defect: exact key, success-only save.
  const setupJava = `      - uses: actions/setup-java@v4\n        with:\n          java-version: 21\n          cache: maven\n`;
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('a', good)}${job('b', setupJava)}`), ['b']);
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('c', restore(false) + '@@' + save('always()'))}`), ['c'], 'no restore-keys');
  const emptyKeys = (v) => `      - uses: actions/cache/restore@v4\n        with:\n          path: ~/.m2/repository\n          key: m2-x\n          restore-keys: ${v}\n`;
  for (const v of ['', '""', "''", '|', '>-', '# todo', '"" # todo', '\n            - ""', '\n            - # none', '|\n            # none'])
    assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('s', emptyKeys(v) + '@@' + save('success()', 'm2-x') + save('failure()'))}`), ['s'], `empty restore-keys ${JSON.stringify(v)}`);
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('t', emptyKeys('|\n            m2-') + '@@' + save('success()', 'm2-x') + save('failure()'))}`), [], 'block-scalar restore-keys');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('u', emptyKeys('\n            - m2- # prefix') + '@@' + save('success()', 'm2-x') + save('failure()'))}`), [], 'list restore-keys with comment');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('d', restore(true) + '@@' + save('success()', 'm2-x'))}`), ['d'], 'no save on failure');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('g', restore(true) + '@@' + save('always()', 'm2-x'))}`), ['g'], 'failed run may occupy the exact key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('h', restore(true) + '@@' + save('failure()', 'm2-x'))}`), ['h'], 'failure save under the exact key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('i', restore(true) + '@@' + save('always()'))}`), [], 'always() save under a run-unique key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('e', restore(true))}`), ['e'], 'no save');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('j', restore(true) + '@@' + save('failure()'))}`), ['j'], 'failure-only save: a successful cold run discards its downloads');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('k', restore(true) + '@@' + save('success()', 'm2-x') + save('success() && always()'))}`), ['k'], 'success() && always() runs on success only');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('l', restore(true) + '@@' + save('success()', 'm2-x') + save('failure() || always()'))}`), ['l'], '|| is not understood: fail closed');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('m', restore(true) + '@@' + save('success()', 'm2-x') + save('!failure()'))}`), ['m'], 'negated status check: fail closed');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('n', restore(true) + '@@' + save("steps.m2.outputs.cache-hit != 'true'", 'm2-x') + save("failure() && steps.m2.outputs.cache-hit != 'true'"))}`), [], 'no status check is implicit success()');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('p', restore(true) + '@@' + save('success()', 'm2-x') + save('failure()', 'm2-x-partial-github.run_id'))}`), ['p'], 'literal github.run_id text is a constant key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('q', restore(true) + '@@' + save('|', 'm2-x') + save('failure()'))}`), ['q'], 'block-scalar if: is not an implicit success()');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('v', restore(true) + '@@' + save("'failure()'", 'm2-x') + save('failure()'))}`), ['v'], 'quoted if: fails closed');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('o', restore(true) + '@@' + save('!cancelled()'))}`), [], '!cancelled() covers both under a run-unique key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('r', '@@' + restore(true) + save('success()', 'm2-x') + save('failure()'))}`), ['r'], 'restore after the mvn step leaves it cold');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('p', restore(true) + save('success()', 'm2-x') + save('failure()'))}`), ['p'], 'saves before mvn cannot hold its downloads');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('q', restore(true) + save('success()', 'm2-x') + '@@' + save('failure()'))}`), ['q'], 'success save before mvn');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('v', restore(true) + '@@' + save('success()', 'other-x') + save('failure()'))}`), ['v'], 'success save under a key no restore retrieves');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('w', restore(true) + '@@' + save('success()', 'm2-x') + save('failure()', 'zz-${{ github.run_id }}'))}`), ['w'], 'failure save under a key no restore-keys prefix matches');
  const idRestore = `      - id: m2\n        uses: actions/cache/restore@v4\n        with:\n          path: ~/.m2/repository\n          key: m2-x\n          restore-keys: m2-\n`;
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('y', idRestore + '@@' + save('success()', '${{ steps.m2.outputs.cache-primary-key }}') + save('failure()'))}`), [], 'cache-primary-key output');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n${job('z', idRestore + '@@' + save('success()', '${{ steps.other.outputs.cache-primary-key }}') + save('failure()'))}`), ['z'], 'another step\'s primary key');
  assert.deepEqual(uncachedMavenJobs(`jobs:\n  f:\n    steps:\n      - run: npm test\n`), [], 'non-Maven job');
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
  // Release/publish workflows start cold by design: they must not restore a
  // cache main-branch CI can write (#2286, guarded by workflow-hardening.test.mjs).
  const release = (f) => /^(release|publish)-/.test(f.split(/[\\/]/).pop());
  for (const p of ciFiles().filter((f) => f.startsWith(join('.github', 'workflows')) && !release(f))) {
    assert.deepEqual(uncachedMavenJobs(readFileSync(join(root, p), 'utf8')), [], `${p}: every Maven job needs an actions/cache/restore of ~/.m2/repository with restore-keys and a failure-run actions/cache/save under a github.run_id key (#2506)`);
  }
  const cfg = readFileSync(join(root, 'clients', 'nano-bernd-jvm', '.mvn', 'maven.config'), 'utf8');
  assert.match(cfg, /maven\.wagon\.http\.retryHandler\.count=\d/);
  // Resolver 2.x (Maven 3.10+/4) reads aether.transport.*; 1.x reads aether.connector.*.
  for (const ns of ['connector', 'transport']) {
    assert.match(cfg, new RegExp(`aether\\.${ns}\\.http\\.retryHandler\\.count=0*[1-9]`));
    assert.match(cfg, new RegExp(`aether\\.${ns}\\.http\\.retryHandler\\.serviceUnavailable=.*403`));
  }
});
