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
/** Prefixes under which the OPERATOR chooses the rest of the name (secret
 * `<name>` is read from `NANOBPMN_SECRET_<name>`), so an example such as
 * `NANOBPMN_SECRET_SMTP_PASSWORD` is valid when the prefix itself is read. */
const OPERATOR_NAMESPACES = ['NANOBPMN_SECRET_'];
const SKIP_DIRS = new Set(['target', 'node_modules', 'dist', 'pkg', '.git', 'generated', 'generated-console']);

/** Env-var names mentioned in a markdown text. A name ending in `_` is a
 * prefix (e.g. `NANOBPMN_SECRET_` in `NANOBPMN_SECRET_<name>`), and a
 * placeholder suffix is not part of the name, so both are checked as
 * prefixes. */
export function envNames(markdown) {
  const names = new Set();
  for (const m of markdown.matchAll(/\b((?:NANOBPMN?|NANO|PROCESSOS)_[A-Z0-9_]*[A-Z0-9])(_?<)?/g)) {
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

/** Whether `name` is read somewhere: a quoted literal (`"NAME"`, `'NAME=`,
 * `` `NAME_ ``), a shell expansion (`$NAME`, `${NAME`) or a shell assignment. */
export function isReferenced(name, sources) {
  const esc = name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const re = new RegExp(`["'\`]${esc}|\\$\\{?${esc}\\b|^\\s*(export\\s+)?${esc}=`, 'm');
  return sources.some((s) => re.test(s));
}

test('envNames extracts names and prefixes', () => {
  assert.deepEqual(envNames('Set `NANOBPM_API_TOKEN` and `NANOBPMN_SECRET_<name>`; `PROCESSOS_BIND`.'), [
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
});

test('every env var named in the operator docs is read by the code', () => {
  const sources = SOURCE_DIRS.filter((d) => existsSync(join(root, d)))
    .flatMap((d) => walk(join(root, d), []))
    .map((p) => readFileSync(p, 'utf8'));
  const missing = [];
  for (const doc of docFiles()) {
    for (const name of envNames(readFileSync(join(root, doc), 'utf8'))) {
      const ns = OPERATOR_NAMESPACES.find((p) => name.startsWith(p) && name !== p);
      if (!isReferenced(ns ?? name, sources)) missing.push(`${doc}: ${name}`);
    }
  }
  assert.deepEqual(missing, [], `documented env vars not found in the code:\n${missing.join('\n')}`);
});
