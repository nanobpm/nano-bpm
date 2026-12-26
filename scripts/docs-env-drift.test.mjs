// Guard (#2438): the user-facing docs must not name an environment variable
// the code does not read. README.md, docs/upgrading.md and the release-notes
// drafts under docs/releases/ document settings for operators; a renamed or
// misspelled variable there silently misconfigures a deployment (the setting
// is ignored, or a secure default the operator meant to open stays closed).
// The source of truth is the code: every documented `NANOBPM_*`, `NANOBPMN_*`,
// and `NANO_*` name must appear as a quoted string literal (or a
// shell `$VAR` / `VAR=` use) in the sources of this repo.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync, existsSync } from 'node:fs';
import { dirname, join, extname } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

/** Docs whose env-var names are checked. */
export function docFiles() {
  const rel = ['README.md', 'docs/upgrading.md'];
  const upgrading = join(root, 'docs', 'upgrading');
  if (existsSync(upgrading)) {
    for (const f of readdirSync(upgrading)) if (f.endsWith('.md')) rel.push(`docs/upgrading/${f}`);
  }
  const releases = join(root, 'docs', 'releases');
  if (existsSync(releases)) {
    for (const f of readdirSync(releases)) if (f.endsWith('.md')) rel.push(`docs/releases/${f}`);
  }
  return rel;
}

/** Source trees (and file types) that read configuration. */
const SOURCE_DIRS = ['server', 'engine-core', 'read-model', 'engine-wasm', 'scripts', 'clients', 'console/src'];
const SOURCE_EXT = new Set(['.rs', '.ts', '.tsx', '.mjs', '.js', '.cjs', '.sh', '.py']);
/** Documented EXAMPLE names whose suffix the operator chooses (secret
 * `<name>` is read from `NANOBPMN_SECRET_<name>`), mapped to the prefix the
 * code reads. Explicit, not a wildcard: every other name under such a prefix
 * (e.g. `NANOBPMN_SECRET_RESOLUTION_ENABLED`) is a configuration setting and
 * is validated in full. */
export const OPERATOR_EXAMPLES = new Map([['NANOBPMN_SECRET_SMTP_PASSWORD', 'NANOBPMN_SECRET_']]);
const SKIP_DIRS = new Set(['target', 'node_modules', 'dist', 'pkg', '.git', 'generated', 'generated-console', 'tests', '__tests__', 'fixtures']);

/** Env-var names mentioned in a markdown text. A name ending in `_` is a
 * prefix (e.g. `NANOBPMN_SECRET_` in `NANOBPMN_SECRET_<name>`, or `X_*`), and a
 * placeholder suffix is not part of the name, so both are checked as
 * prefixes. */
export function envNames(markdown) {
  const names = new Set();
  for (const m of markdown.matchAll(/\b((?:NANOBPMN?|NANO)_[A-Z0-9_]*[A-Z0-9])(_?<|_\*)?/g)) {
    names.add(m[2] ? `${m[1]}_` : m[1]);
  }
  return [...names].sort();
}

function walk(dir, out) {
  for (const f of readdirSync(dir)) {
    if (SKIP_DIRS.has(f)) continue;
    const p = join(dir, f);
    const st = statSync(p);
    if (st.isDirectory()) walk(p, out);
    else if (SOURCE_EXT.has(extname(f)) && !/\.(test|spec)\.[cm]?[jt]sx?$/.test(f) && !/^test_.*\.py$/.test(f)) out.push(p);
  }
  return out;
}

/** Drop whole-line comments (`//`, `//!`, `///`, `#`, block-comment `*`
 * lines) so a backticked doc-comment mention does not count as a read. Only
 * whole-line comments are dropped: a trailing `// ...` after code is kept,
 * because `//` also appears inside string literals (URLs) and stripping it
 * would need a tokenizer. */
export function stripComments(src) {
  return src.replace(/^\s*(?:\/\/|#(?!!)|\/?\*).*$/gm, '');
}

/** Drop test-only code so a fixture name (e.g. a credential-name test case)
 * does not count as a configuration read: every Rust `#[cfg(test)] mod x {`
 * block is removed up to its matching brace. Braces inside string, raw
 * string and char literals and comments are skipped (`RUST_SKIP`), so a
 * `"{{"` format string cannot shift the match. Test files and `tests/` directories are already skipped by `walk`. */
const RUST_SKIP = /^(?:\/\/[^\n]*|\/\*[\s\S]*?\*\/|b?r(#*)"[\s\S]*?"\1|b?"(?:[^"\\]|\\[\s\S])*"|b?'(?:[^'\\\n]|\\[^'\n]{1,10})')/;

export function stripTests(src) {
  const re = /^[ \t]*#\[cfg\(test\)\]\s*(?:pub(?:\([a-z]+\))?\s+)?mod\s+\w+\s*\{/gm;
  let out = '';
  let from = 0;
  for (let m = re.exec(src); m; m = re.exec(src)) {
    if (m.index < from) continue;
    out += src.slice(from, m.index);
    let depth = 1;
    let i = m.index + m[0].length;
    while (i < src.length && depth > 0) {
      const skip = RUST_SKIP.exec(src.slice(i, i + 4096));
      if (skip) {
        i += skip[0].length;
        continue;
      }
      if (src[i] === '{') depth++;
      else if (src[i] === '}') depth--;
      i++;
    }
    from = i;
    re.lastIndex = i;
  }
  return out + src.slice(from);
}

/** Whether `name` is read somewhere: a quoted literal (`"NAME"`, `'NAME=`),
 * a shell expansion (`$NAME`, `${NAME`) or a shell assignment. A concrete
 * name must end at an identifier boundary, so a truncated doc name
 * (`NANOBPM_API_TOKE`) does not match the literal `"NANOBPM_API_TOKEN"`; a
 * prefix (ending in `_`) may be followed by more characters. */
export function isReferenced(name, sources) {
  const esc = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const end = name.endsWith('_') ? '' : '(?![A-Za-z0-9_])';
  const re = new RegExp(`["'\`]${esc}${end}|\\$\\{?${esc}${end}|^\\s*(export\\s+)?${esc}=`, 'm');
  return sources.some((s) => re.test(stripComments(stripTests(s))));
}

test('envNames extracts names and prefixes', () => {
  assert.deepEqual(envNames('Set `NANOBPM_API_TOKEN` and `NANOBPMN_SECRET_<name>`; `NANO_BASE_URL`; `NANOBPMN_CLUSTER_TLS_*`.'), [
    'NANOBPMN_CLUSTER_TLS_',
    'NANOBPMN_SECRET_',
    'NANOBPM_API_TOKEN',
    'NANO_BASE_URL',
  ]);
});

test('isReferenced needs a real use, not a comment mention', () => {
  assert.ok(isReferenced('NANOBPM_LISTEN', ['pub const LISTEN_ENV: &str = "NANOBPM_LISTEN";']));
  assert.ok(isReferenced('NANOBPM_LISTEN', ['export NANOBPM_LISTEN=0.0.0.0']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', ['// see NANOBPM_LISTEN']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', ['"NANOBPM_LISTEX"']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', ['//! `NANOBPM_LISTEN`']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', ['/// "NANOBPM_LISTEN" binds']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', ['# export NANOBPM_LISTEN=x']));
  assert.ok(!isReferenced('NANOBPM_LISTEN', [' * `NANOBPM_LISTEN`']));
  // Documented limit: only whole-line comments are ignored.
  assert.ok(isReferenced('NANOBPM_LISTEN', ['let x = 1; // "NANOBPM_LISTEN"']));
  assert.ok(isReferenced('NANOBPM_LISTEN', ['let u = "http://x"; let n = "NANOBPM_LISTEN";']));
});

test('isReferenced ignores test-only fixture names', () => {
  const src = 'const A: &str = "NANOBPMN_DB_PASSWORD";\n#[cfg(test)]\nmod tests {\n    const N: &str = "NANOBPMN_DB_PASS";\n}\n';
  assert.ok(isReferenced('NANOBPMN_DB_PASSWORD', [src]));
  assert.ok(!isReferenced('NANOBPMN_DB_PASS', [src]));
  assert.ok(isReferenced('NANOBPM_X', ['#[cfg(test)]\nfn helper() {}\nconst X: &str = "NANOBPM_X";']));
  // A mid-file test module: production code after it still counts.
  const mid = '#[cfg(test)]\nmod tests {\n    fn f() { let _ = "NANOBPM_T"; }\n}\nconst Y: &str = "NANOBPM_Y";\n';
  assert.ok(isReferenced('NANOBPM_Y', [mid]));
  assert.ok(!isReferenced('NANOBPM_T', [mid]));
  // Braces inside literals do not end (or extend) the test module early.
  const lit = '#[cfg(test)]\nmod t {\n    fn f() { let _ = ("}}", \'{\', r#"{"#, "NANOBPM_T"); }\n}\nconst Y: &str = "NANOBPM_Y";\n';
  assert.ok(isReferenced('NANOBPM_Y', [lit]));
  assert.ok(!isReferenced('NANOBPM_T', [lit]));
});

test('isReferenced rejects truncated names but accepts explicit prefixes', () => {
  assert.ok(!isReferenced('NANOBPM_API_TOKE', ['"NANOBPM_API_TOKEN"']));
  assert.ok(!isReferenced('NANOBPM_API_TOKE', ['echo $NANOBPM_API_TOKEN']));
  assert.ok(!isReferenced('NANOBPM_API_TOKE', ['echo ${NANOBPM_API_TOKEN}']));
  assert.ok(!isReferenced('NANOBPM_API_TOKE', ['export NANOBPM_API_TOKEN=x']));
  assert.ok(isReferenced('NANOBPMN_SECRET_', ['format!("NANOBPMN_SECRET_{name}")']));
});

test('only explicit secret examples are exempt from full-name validation', () => {
  assert.equal(OPERATOR_EXAMPLES.get('NANOBPMN_SECRET_RESOLUTION_ENABLEDD'), undefined);
  assert.equal(OPERATOR_EXAMPLES.get('NANOBPMN_SECRET_ENV_PREFIXX'), undefined);
  assert.ok(!isReferenced('NANOBPMN_SECRET_RESOLUTION_ENABLEDD', ['"NANOBPMN_SECRET_RESOLUTION_ENABLED"']));
});

test('every env var named in the operator docs is read by the code', () => {
  const sources = SOURCE_DIRS.filter((d) => existsSync(join(root, d)))
    .flatMap((d) => walk(join(root, d), []))
    .map((p) => readFileSync(p, 'utf8'));
  const missing = [];
  for (const doc of docFiles()) {
    for (const name of envNames(readFileSync(join(root, doc), 'utf8'))) {
      if (!isReferenced(OPERATOR_EXAMPLES.get(name) ?? name, sources)) missing.push(`${doc}: ${name}`);
    }
  }
  assert.deepEqual(missing, [], `documented env vars not found in the code:\n${missing.join('\n')}`);
});
