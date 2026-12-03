// Guard (#2288): every release artifact is verifiable, and no publish path
// rests on a long-lived credential.
//
// Release binaries once shipped with no checksum, signature or attestation, the
// S3 mirror used a static IAM access key, the plugin-repo publish used a
// personal access token that overwrote a rolling release with `--clobber`, and
// npm provenance was force-disabled. A consumer could not detect a replaced
// binary, and a leaked key or PAT was a standing publish credential.
//
// The rules, for every workflow under .github/workflows and the release scripts:
//   1. A workflow that publishes binaries (`gh release upload` of a `dist/`
//      directory) writes a SHA256SUMS file and attests build provenance
//      (actions/attest-build-provenance) for the same files, and grants
//      `id-token: write` + `attestations: write` to do it.
//   2. No static cloud key: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
//      never appear; S3 access goes through OIDC role assumption
//      (aws-actions/configure-aws-credentials with `role-to-assume`).
//   3. No personal access token: `secrets.C8CTL_PLUGIN_REPO_TOKEN` (or any
//      other `secrets.*TOKEN` used as GH_TOKEN) is gone; cross-repo writes use
//      a short-lived GitHub App installation token.
//   4. No `--clobber` on a release upload: published assets are immutable.
//   5. npm provenance is never disabled (`NPM_CONFIG_PROVENANCE: 'false'` or
//      `--provenance=false`): the repository is public.
//
// Run: node --test scripts/release-supply-chain.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const WORKFLOWS = join(root, '.github', 'workflows');

/** Workflow texts with full-line and trailing comments stripped. */
function workflows() {
  return readdirSync(WORKFLOWS)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((file) => ({ file, text: stripComments(readFileSync(join(WORKFLOWS, file), 'utf8')) }));
}

export function stripComments(text) {
  return text
    .split('\n')
    .map((l) => l.replace(/(^|\s)#.*$/, ''))
    .join('\n');
}

const RELEASE_SCRIPTS = readdirSync(join(root, 'scripts'))
  .filter((f) => /release[\w-]*\.(mjs|js|sh)$/.test(f) && !/\.test\./.test(f))
  .map((file) => ({ file: `scripts/${file}`, text: stripComments(readFileSync(join(root, 'scripts', file), 'utf8')) }));

/** Does the workflow attach binaries to a GitHub release (directly or via the helper)? */
export function publishesBinaryAssets(text) {
  return /\bgh release upload\b|scripts\/publish-release-assets\.sh\b/.test(text);
}

/** Why a workflow breaks rules 1-4 (empty when it is clean). */
export function binaryViolations(text) {
  const why = [];
  const publishesBinaries = publishesBinaryAssets(text);
  if (publishesBinaries) {
    if (!/\bsha256sum\b[^\n]*SHA256SUMS|SHA256SUMS[^\n]*\bsha256sum\b/.test(text))
      why.push('publishes binaries without writing a SHA256SUMS file');
    if (!/uses:\s*actions\/attest-build-provenance@/.test(text))
      why.push('publishes binaries without actions/attest-build-provenance');
    if (!/^\s*id-token:\s*write\b/m.test(text) || !/^\s*attestations:\s*write\b/m.test(text))
      why.push('attestation needs `id-token: write` and `attestations: write`');
  }
  if (/\bAWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)\b/.test(text))
    why.push('uses a static AWS access key instead of OIDC role assumption');
  if (/\baws s3\b/.test(text) && !/configure-aws-credentials@[\s\S]*role-to-assume:/.test(text))
    why.push('touches S3 without OIDC role assumption (configure-aws-credentials role-to-assume)');
  if (/secrets\.C8CTL_PLUGIN_REPO_TOKEN\b/.test(text))
    why.push('uses the C8CTL_PLUGIN_REPO_TOKEN personal access token');
  if (/\bgh release upload\b[^\n]*--clobber\b/.test(text))
    why.push('overwrites published release assets with --clobber');
  return why;
}

/** Why a text disables npm provenance (empty when it does not). */
export function provenanceViolations(text) {
  return /NPM_CONFIG_PROVENANCE\s*[:=]\s*["']?false\b|--provenance=false\b|"provenance"\s*:\s*false\b/.test(text)
    ? ['disables npm provenance']
    : [];
}

/** Every published npm manifest in the repo (publishConfig can disable provenance too). */
function npmManifests() {
  const out = [];
  const walk = (dir, rel, depth) => {
    for (const e of readdirSync(dir, { withFileTypes: true })) {
      if (e.name === 'node_modules' || e.name.startsWith('.') || e.name === 'target') continue;
      const p = join(dir, e.name);
      const r = rel ? `${rel}/${e.name}` : e.name;
      if (e.isDirectory() && depth < 3) walk(p, r, depth + 1);
      else if (e.isFile() && /^(pkg\.)?package\.json$/.test(e.name)) out.push({ file: r, text: readFileSync(p, 'utf8') });
    }
  };
  walk(root, '', 0);
  return out;
}

test('binaryViolations: an unverifiable, credentialed publish is flagged; a clean one is not', () => {
  const bad = [
    'env:',
    '  AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}',
    'steps:',
    '  - env: { GH_TOKEN: ${{ secrets.C8CTL_PLUGIN_REPO_TOKEN }} }',
    '    run: gh release upload binaries dist/* --clobber',
    '  - run: aws s3 cp dist/x s3://b/x',
  ].join('\n');
  assert.equal(binaryViolations(bad).length, 7);
  const good = [
    'permissions:',
    '  id-token: write',
    '  attestations: write',
    'steps:',
    '  - run: (cd dist && sha256sum * > SHA256SUMS)',
    '  - uses: actions/attest-build-provenance@v3',
    '  - uses: aws-actions/configure-aws-credentials@v5',
    '    with:',
    '      role-to-assume: ${{ vars.ROLE }}',
    '  - run: gh release upload v1 dist/*',
    '  - run: aws s3 cp dist/x s3://b/x',
  ].join('\n');
  assert.deepEqual(binaryViolations(good), []);
});

test('provenanceViolations: disabling provenance is flagged', () => {
  assert.equal(provenanceViolations("NPM_CONFIG_PROVENANCE: 'false'").length, 1);
  assert.equal(provenanceViolations('env: { ...process.env, NPM_CONFIG_PROVENANCE: "false" }').length, 1);
  assert.equal(provenanceViolations('"publishConfig": { "provenance": false }').length, 1);
  assert.deepEqual(provenanceViolations("NPM_CONFIG_PROVENANCE: 'true'"), []);
});

test('every binary publish is checksummed, attested, and free of long-lived credentials', () => {
  // Non-vacuous: both binary trains must still be recognised as publishing.
  const publishing = workflows().filter(({ text }) => publishesBinaryAssets(text)).map(({ file }) => file);
  assert.deepEqual(publishing.sort(), ['publish-c8ctl-binaries.yml', 'publish-processos-binaries.yml']);
  const offenders = workflows().flatMap(({ file, text }) => binaryViolations(text).map((w) => `${file}: ${w}`));
  for (const { file, text } of RELEASE_SCRIPTS)
    if (/\bgh release upload\b[^\n]*--clobber\b/.test(text)) offenders.push(`${file}: overwrites release assets with --clobber`);
  assert.deepEqual(offenders, []);
});

test('no workflow or release script disables npm provenance', () => {
  const offenders = [...workflows(), ...RELEASE_SCRIPTS, ...npmManifests()].flatMap(({ file, text }) =>
    provenanceViolations(text).map((w) => `${file}: ${w}`),
  );
  assert.deepEqual(offenders, []);
});
