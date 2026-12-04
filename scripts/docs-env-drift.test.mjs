// Guard (#2438): the user-facing docs must not name an environment variable
// the code does not read. README.md, docs/upgrading.md and the release-notes
// drafts under docs/releases/ document settings for operators; a renamed or
// misspelled variable there silently misconfigures a deployment (the setting
// is ignored, or a secure default the operator meant to open stays closed).
// The source of truth is the code: every documented `NANOBPM_*`, `NANOBPMN_*`,
// `NANO_*` and `PROCESSOS_*` name must appear as a quoted string literal (or a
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
  const releases = join(root, 'docs', 'releases');
  if (existsSync(releases)) {
    for (const f of readdirSync(releases)) if (f.endsWith('.md')) rel.push(`docs/releases/${f}`);
  }
  return rel;
}

/** Source trees (and file types) that read configuration. */
const SOURCE_DIRS = ['server', 'engine-core', 'read-model', 'processos', 'engine-wasm', 'scripts', 'clients', 'console/src'];
const SOURCE_EXT = new Set(['.rs', '.ts', '.tsx', '.mjs', '.js', '.cjs', '.sh', '.py']);
/** Documented EXAMPLE names whose suffix the operator chooses (secret
 * `<name>` is read from `NANOBPMN_SECRET_<name>`), mapped to the prefix the
 * code reads. Explicit, not a wildcard: every other name under such a prefix
 * (e.g. `NANOBPMN_SECRET_RESOLUTION_ENABLED`) is a configuration setting and
 * is validated in full. */
export const OPERATOR_EXAMPLES = new Map([['NANOBPMN_SECRET_SMTP_PASSWORD', 'NANOBPMN_SECRET_']]);
const SKIP_DIRS = new Set(['target', 'node_modules', 'dist', 'pkg', '.git', 'generated', 'generated-console']);

/** Env-var names mentioned in a markdown text. A name ending in `_` is a
 * prefix (e.g. `NANOBPMN_SECRET_` in `NANOBPMN_SECRET_<name>`, or `X_*`), and a
 * placeholder suffix is not part of the name, so both are checked as
 * prefixes. */
export function envNames(markdown) {
  const names = new Set();
  for (const m of markdown.matchAll(/\b((?:NANOBPMN?|NANO|PROCESSOS)_[A-Z0-9_]*[A-Z0-9])(_?<|_\*)?/g)) {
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
    else if (SOURCE_EXT.has(extname(f)) && !/\.test\.m?js$/.test(f)) out.push(p);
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

/** Whether `name` is read somewhere: a quoted literal (`"NAME"`, `'NAME=`),
 * a shell expansion (`$NAME`, `${NAME`) or a shell assignment. A concrete
 * name must end at an identifier boundary, so a truncated doc name
 * (`NANOBPM_API_TOKE`) does not match the literal `"NANOBPM_API_TOKEN"`; a
 * prefix (ending in `_`) may be followed by more characters. */
export function isReferenced(name, sources) {
  const esc = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const end = name.endsWith('_') ? '' : '(?![A-Za-z0-9_])';
  const re = new RegExp(`["'\`]${esc}${end}|\\$\\{?${esc}${end}|^\\s*(export\\s+)?${esc}=`, 'm');
  return sources.some((s) => re.test(stripComments(s)));
}

test('envNames extracts names and prefixes', () => {
  assert.deepEqual(envNames('Set `NANOBPM_API_TOKEN` and `NANOBPMN_SECRET_<name>`; `PROCESSOS_BIND`; `NANOBPMN_CLUSTER_TLS_*`.'), [
    'NANOBPMN_CLUSTER_TLS_',
    'NANOBPMN_SECRET_',
    'NANOBPM_API_TOKEN',
    'PROCESSOS_BIND',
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
