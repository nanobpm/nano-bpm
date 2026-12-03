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
//   1. Every JOB that publishes binaries (`gh release upload` or the helper)
//      itself writes a SHA256SUMS file (`sha256sum ... > SHA256SUMS`), attests
//      build provenance for exactly those files
//      (actions/attest-build-provenance `subject-checksums: ...SHA256SUMS`), and
//      has effective `id-token: write` + `attestations: write`. A sibling job's
//      safeguards do not count.
//   2. No static cloud key: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
//      never appear; S3 access goes through OIDC role assumption
//      (aws-actions/configure-aws-credentials with `role-to-assume`, no
//      static-key inputs) in the job that touches S3, with `id-token: write`.
//   3. No personal access token: no `secrets.*` (other than the per-run
//      GITHUB_TOKEN) is used as a GitHub token under any name; plugin-repo
//      writes take GH_TOKEN from a create-github-app-token output scoped to
//      c8ctl-plugin-nano.
//   4. No `--clobber` on a release upload: published assets are immutable.
//   5. npm provenance is never disabled (`NPM_CONFIG_PROVENANCE: 'false'` or
//      `--provenance=false`): the repository is public.
//
// Run: node --test scripts/release-supply-chain.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync, spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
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

/**
 * Split a workflow into its top-level preamble and its jobs (2-space keys
 * under `jobs:`), so every rule is checked against the job that publishes,
 * never satisfied by a sibling job.
 */
export function splitJobs(text) {
  const lines = text.split('\n');
  const at = lines.findIndex((l) => /^jobs:\s*$/.test(l));
  if (at < 0) return { preamble: text, jobs: [] };
  const jobs = [];
  for (const l of lines.slice(at + 1)) {
    const m = /^ {2}([A-Za-z0-9_-]+):\s*$/.exec(l);
    if (m) jobs.push({ name: m[1], text: '' });
    else if (jobs.length) jobs[jobs.length - 1].text += `${l}\n`;
  }
  return { preamble: lines.slice(0, at).join('\n'), jobs };
}

/** The permissions block that applies to a job (its own, else the workflow's). */
function effectivePermissions(preamble, job) {
  const block = (t, indent) => {
    const m = new RegExp(`^${indent}permissions:[^\\n]*\\n((?:${indent} +[^\\n]*\\n?)*)`, 'm').exec(t);
    return m ? m[0] : null;
  };
  return block(job, ' {4}') ?? block(`${preamble}\n`, '') ?? '';
}

const grants = (perms, scope) => new RegExp(`\\b${scope}:\\s*write\\b|permissions:\\s*write-all\\b`).test(perms);

/** Why a workflow breaks rules 1-4 (empty when it is clean). */
export function binaryViolations(text) {
  const why = [];
  const { preamble, jobs } = splitJobs(text);
  for (const { name, text: job } of jobs.length ? jobs : [{ name: '(top level)', text }]) {
    const perms = effectivePermissions(preamble, job);
    if (publishesBinaryAssets(job)) {
      // A writer, not a `sha256sum --check` of an existing manifest.
      if (!/\bsha256sum\b(?![^\n]*--check)[^\n]*>\s*SHA256SUMS\b/.test(job))
        why.push(`${name}: publishes binaries without writing a SHA256SUMS file`);
      const attest = /uses:\s*actions\/attest-build-provenance@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      if (!attest) why.push(`${name}: publishes binaries without actions/attest-build-provenance`);
      else if (!/subject-checksums:\s*\S*SHA256SUMS\b/.test(attest[1]))
        why.push(`${name}: attestation does not cover the files listed in SHA256SUMS (subject-checksums)`);
      if (!grants(perms, 'id-token') || !grants(perms, 'attestations'))
        why.push(`${name}: attestation needs \`id-token: write\` and \`attestations: write\` on this job`);
    }
    if (/\baws s3\b/.test(job)) {
      const creds = /uses:\s*aws-actions\/configure-aws-credentials@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      if (!creds || !/role-to-assume:/.test(creds[1]))
        why.push(`${name}: touches S3 without OIDC role assumption (configure-aws-credentials role-to-assume)`);
      else if (/aws-(access-key-id|secret-access-key|session-token):/.test(creds[1]))
        why.push(`${name}: assumes the S3 role with static keys instead of OIDC`);
      if (!grants(perms, 'id-token')) why.push(`${name}: S3 OIDC role assumption needs \`id-token: write\` on this job`);
      // The role trust is scoped to a protected environment, not just a tag glob.
      if (!/^ {4}environment:\s*\S/m.test(job)) why.push(`${name}: S3 publish job must run in a protected \`environment:\``);
    }
    // Cross-repo writes to the plugin repo use a GitHub App token scoped to it.
    if (/\bPLUGIN_REPO\b|c8ctl-plugin-nano/.test(job) && /GH_TOKEN:/.test(job)) {
      const app = /- name:[^\n]*\n\s+id:\s*([\w-]+)\s*\n\s+uses:\s*actions\/create-github-app-token@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      const scoped = app && /repositories:\s*c8ctl-plugin-nano\b/.test(app[2]);
      const tokens = [...job.matchAll(/GH_TOKEN:\s*([^\n]*)/g)].map((m) => m[1].trim());
      if (!scoped || tokens.some((t) => t !== `\${{ steps.${app[1]}.outputs.token }}`))
        why.push(`${name}: plugin-repo writes must use a create-github-app-token output scoped to c8ctl-plugin-nano`);
    }
  }
  if (/\bAWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)\b/.test(text))
    why.push('uses a static AWS access key instead of OIDC role assumption');
  // No long-lived token of any name (the default GITHUB_TOKEN is per-run).
  for (const m of text.matchAll(/\b(?:GH_TOKEN|GITHUB_TOKEN|token):\s*\$\{\{\s*secrets\.(\w+)/g))
    if (m[1] !== 'GITHUB_TOKEN') why.push(`uses the long-lived secret ${m[1]} as a GitHub token`);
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

const GOOD = [
  'permissions:',
  '  contents: read',
  'jobs:',
  '  publish:',
  '    environment: release',
  '    permissions:',
  '      id-token: write',
  '      attestations: write',
  '    steps:',
  '      - run: (cd dist && sha256sum -- * > SHA256SUMS)',
  '      - uses: actions/attest-build-provenance@v3',
  '        with:',
  '          subject-checksums: dist/SHA256SUMS',
  '      - name: Mint',
  '        id: plugin-token',
  '        uses: actions/create-github-app-token@v3',
  '        with:',
  '          repositories: c8ctl-plugin-nano',
  '      - uses: aws-actions/configure-aws-credentials@v5',
  '        with:',
  '          role-to-assume: ${{ vars.ROLE }}',
  '      - env:',
  '          GH_TOKEN: ${{ steps.plugin-token.outputs.token }}',
  '        run: scripts/publish-release-assets.sh "$PLUGIN_REPO" v1 dist t n',
  '      - run: aws s3 cp dist/x s3://b/x',
].join('\n');

test('binaryViolations: a clean publish job passes', () => {
  assert.deepEqual(binaryViolations(GOOD), []);
});

test('binaryViolations: an unverifiable, credentialed publish is flagged', () => {
  const bad = [
    'env:',
    '  AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}',
    'jobs:',
    '  publish:',
    '    steps:',
    '      - env: { GH_TOKEN: ${{ secrets.C8CTL_PLUGIN_REPO_TOKEN }} }',
    '        run: gh release upload binaries dist/* --repo "$PLUGIN_REPO" --clobber',
    '      - run: aws s3 cp dist/x s3://b/x',
  ].join('\n');
  const why = binaryViolations(bad).join('\n');
  for (const re of [/SHA256SUMS file/, /attest-build-provenance/, /attestations: write/, /role-to-assume/,
    /S3 OIDC role assumption needs/, /protected `environment:`/, /create-github-app-token/, /static AWS access key/, /C8CTL_PLUGIN_REPO_TOKEN/, /--clobber/])
    assert.match(why, re);
});

test('binaryViolations: safeguards in a sibling job do not cover the publishing job', () => {
  // Checksum + attestation live in `sign`; the upload in `upload` has neither.
  const twoJobs = [
    'jobs:',
    '  sign:',
    '    permissions:',
    '      id-token: write',
    '      attestations: write',
    '    steps:',
    '      - run: (cd dist && sha256sum -- * > SHA256SUMS)',
    '      - uses: actions/attest-build-provenance@v3',
    '        with:',
    '          subject-checksums: dist/SHA256SUMS',
    '  upload:',
    '    steps:',
    '      - run: gh release upload v1 dist/*',
  ].join('\n');
  const why = binaryViolations(twoJobs).join('\n');
  assert.match(why, /upload: publishes binaries without writing a SHA256SUMS/);
  assert.match(why, /upload: publishes binaries without actions\/attest-build-provenance/);
  assert.match(why, /upload: attestation needs/);
});

test('binaryViolations: a checksum check is not a manifest writer; attestation must cover SHA256SUMS', () => {
  const t = GOOD.replace('sha256sum -- * > SHA256SUMS', 'sha256sum --check SHA256SUMS > log')
    .replace('subject-checksums: dist/SHA256SUMS', 'subject-path: dist/a.bin');
  const why = binaryViolations(t).join('\n');
  assert.match(why, /without writing a SHA256SUMS/);
  assert.match(why, /does not cover the files listed in SHA256SUMS/);
});

test('binaryViolations: S3 role assumed with static keys or without id-token is flagged', () => {
  const keys = GOOD.replace('role-to-assume: ${{ vars.ROLE }}',
    'role-to-assume: ${{ vars.ROLE }}\n          aws-access-key-id: ${{ vars.K }}\n          aws-secret-access-key: ${{ vars.S }}');
  assert.match(binaryViolations(keys).join('\n'), /static keys instead of OIDC/);
  const noOidc = GOOD.replace('      id-token: write\n', '');
  assert.match(binaryViolations(noOidc).join('\n'), /S3 OIDC role assumption needs/);
});

test('binaryViolations: a PAT under any other name is flagged for plugin writes', () => {
  const pat = GOOD.replace('GH_TOKEN: ${{ steps.plugin-token.outputs.token }}', 'GH_TOKEN: ${{ secrets.SOME_OTHER_PAT }}');
  const why = binaryViolations(pat).join('\n');
  assert.match(why, /SOME_OTHER_PAT/);
  assert.match(why, /create-github-app-token output scoped/);
  const unscoped = GOOD.replace('repositories: c8ctl-plugin-nano', 'repositories: other');
  assert.match(binaryViolations(unscoped).join('\n'), /scoped to c8ctl-plugin-nano/);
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

test('every npm publish workflow enables provenance; manifests do not force it (local bootstrap)', () => {
  const missing = workflows()
    .filter(({ text }) => /\bnpm publish\b|scripts\/bojtos-release\.mjs/.test(text))
    .filter(({ text }) => !/NPM_CONFIG_PROVENANCE:\s*["']?true\b|--provenance\b(?!=false)/.test(text))
    .map(({ file }) => file);
  assert.deepEqual(missing, []);
  // npm rejects provenance outside a supported CI provider, so forcing it in a
  // manifest or release script breaks the documented local first publish.
  const forced = [...RELEASE_SCRIPTS, ...npmManifests()]
    .filter(({ text }) => /NPM_CONFIG_PROVENANCE\s*[:=]\s*["']?true\b|"provenance"\s*:\s*true\b/.test(text))
    .map(({ file }) => file);
  assert.deepEqual(forced, []);
});

test('no workflow or release script disables npm provenance', () => {
  const offenders = [...workflows(), ...RELEASE_SCRIPTS, ...npmManifests()].flatMap(({ file, text }) =>
    provenanceViolations(text).map((w) => `${file}: ${w}`),
  );
  assert.deepEqual(offenders, []);
});

// Behavioural: run publish-release-assets.sh against a fake `gh` backed by a
// directory. `release/.draft` marks a draft; `release/.state.<name>` overrides
// an asset's upload state; `release/.nodigest` hides digests (older GitHub).
function runPublish(setup) {
  const root = mkdtempSync(join(tmpdir(), 'pra-'));
  const rel = join(root, 'release'), dist = join(root, 'dist'), bin = join(root, 'bin');
  mkdirSync(dist); mkdirSync(bin);
  writeFileSync(join(bin, 'gh'), `#!/usr/bin/env bash
rel=${JSON.stringify(rel)}
case "$1 $2" in
  "release view")
    [ -d "$rel" ] || exit 1
    [[ " $* " == *" --json "* ]] || exit 0
    d=false; [ -f "$rel/.draft" ] && d=true
    printf '{"isDraft":%s,"assets":[' "$d"; sep=""
    for f in "$rel"/*; do
      [ -e "$f" ] || continue; n="$(basename "$f")"; st=uploaded
      [ -f "$rel/.state.$n" ] && st="$(cat "$rel/.state.$n")"
      dg="sha256:$(sha256sum "$f" | cut -d' ' -f1)"; [ -f "$rel/.nodigest" ] && dg=""
      printf '%s{"name":"%s","state":"%s","digest":"%s"}' "$sep" "$n" "$st" "$dg"; sep=,
    done
    printf ']}\\n';;
  "release create") mkdir -p "$rel"; [[ " $* " == *" --draft "* ]] && touch "$rel/.draft"; echo "$*" > "$rel/.create";;
  "release upload") cp "$4" "$rel/";;
  "release edit") [[ " $* " == *" --draft=false "* ]] && rm -f "$rel/.draft";;
  "release download")
    d="" p=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; [ "$1" = --pattern ] && p="$2"; shift; done
    mkdir -p "$d"; cp "$rel/$p" "$d/";;
  *) exit 2;;
esac
`, { mode: 0o755 });
  writeFileSync(join(dist, 'a.bin'), 'build-2');
  writeFileSync(join(dist, 'b.bin'), 'b');
  execFileSync('bash', ['-c', 'sha256sum a.bin b.bin > SHA256SUMS'], { cwd: dist });
  setup(rel, dist);
  const script = join(dirname(fileURLToPath(import.meta.url)), 'publish-release-assets.sh');
  const r = spawnSync('bash', [script, 'o/r', 'v1', dist, 't', 'n'], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` }, encoding: 'utf8' });
  const files = existsSync(rel) ? readdirSync(rel).filter((f) => !f.startsWith('.')).sort() : [];
  const draft = existsSync(join(rel, '.draft'));
  const created = existsSync(join(rel, '.create')) ? readFileSync(join(rel, '.create'), 'utf8') : '';
  rmSync(root, { recursive: true, force: true });
  return { status: r.status, files, draft, created, stderr: r.stderr };
}

/** Seed the fake release with `files` ({name: content}) plus a SHA256SUMS over `sums` names. */
function seed(rel, files, sums = []) {
  mkdirSync(rel, { recursive: true });
  for (const [n, c] of Object.entries(files)) writeFileSync(join(rel, n), c);
  if (sums.length) execFileSync('bash', ['-c', `sha256sum ${sums.join(' ')} > SHA256SUMS`], { cwd: rel });
}

test('publish-release-assets: fresh release is created as a draft, filled, then published', () => {
  const r = runPublish(() => {});
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin', 'b.bin']);
  assert.match(r.created, /--draft/);
  assert.equal(r.draft, false);
});

test('publish-release-assets: an identical re-run is idempotent and publishes a leftover draft', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
    writeFileSync(join(rel, '.draft'), '');
  });
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin', 'b.bin']);
  assert.equal(r.draft, false);
});

test('publish-release-assets: identical re-run verifies by download when GitHub reports no digest', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2', '.nodigest': '' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.equal(r.status, 0, r.stderr);
});

test('publish-release-assets: partial earlier upload without SHA256SUMS fails closed', () => {
  const r = runPublish((rel) => seed(rel, { 'a.bin': 'build-1' }));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /not covered by its published SHA256SUMS/);
  assert.deepEqual(r.files, ['a.bin']);
});

test('publish-release-assets: a different published SHA256SUMS fails closed before any upload', () => {
  // Manifest-first interrupted run of ANOTHER build: only SHA256SUMS made it up.
  const r = runPublish((rel) => {
    seed(rel, { 'a.bin': 'build-1', 'b.bin': 'b' }, ['a.bin', 'b.bin']);
    rmSync(join(rel, 'a.bin')); rmSync(join(rel, 'b.bin'));
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /SHA256SUMS that differs/);
  assert.deepEqual(r.files, ['SHA256SUMS']);
});

test('publish-release-assets: an asset whose bytes do not match the manifest fails closed', () => {
  // Same manifest as ours, but the uploaded a.bin is other content (e.g. truncated).
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': '' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /refusing to replace/);
});

test('publish-release-assets: a not-fully-uploaded asset fails closed', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2', '.state.a.bin': 'starter' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /not fully uploaded/);
});
