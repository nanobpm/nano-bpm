// Guard (#1907): GitHub Actions' GITHUB_TOKEN is not permitted to create pull
// requests in this repo ("GitHub Actions is not permitted to create or approve
// pull requests (createPullRequest)"). The v0.12.0 release's allowlist-prune
// job pushed its branch, then failed at `gh pr create`, turning the release run
// red and silently dropping the prune. Every workflow step that runs
// `gh pr create` must therefore set its own step-level GH_TOKEN to a non-
// GITHUB_TOKEN credential (a GitHub App token from
// actions/create-github-app-token, or a dedicated cross-repo secret).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

const indentOf = (line) => line.match(/^ */)[0].length;
// Expression contexts (`github.token`, `secrets.GITHUB_TOKEN`) are
// case-insensitive in GitHub Actions; shell env vars are not.
// Allowlist (fail closed): GH_TOKEN must be exactly ONE single-line
// expression naming an App-token step output or a named non-default secret.
// Anything else -- `||` fallbacks, `env.*` indirection, wrapped/continued
// scalars, shell vars -- is rejected rather than pattern-matched for badness.
const isAllowedToken = (v) => {
  const m = v.trim().replace(/^(['"])(.*)\1$/, '$2').match(/^\$\{\{\s*([^{}]*?)\s*\}\}$/);
  if (!m) return false;
  const e = m[1];
  if (/^steps\.[A-Za-z0-9_-]+\.outputs\.token$/.test(e)) return true;
  const s = e.match(/^secrets\.([A-Za-z_][A-Za-z0-9_]*)$/);
  return !!s && s[1].toUpperCase() !== 'GITHUB_TOKEN';
};
const isDefault = (v) =>
  // Both dot and bracket property-access notation, for both contexts.
  /\bgithub\s*(?:\.\s*token\b|\[\s*['"]token['"]\s*\])|\bsecrets\s*(?:\.\s*github_token\b|\[\s*['"]github_token['"]\s*\])/i.test(v) ||
  /\$\{?GITHUB_TOKEN\b/.test(v);

/** Offending `gh pr create` lines: the enclosing step has no step-level
 * GH_TOKEN, or it may resolve to GITHUB_TOKEN (including as a `||` fallback). */
export function prCreateOffenders(text) {
  const lines = text.split('\n');
  const out = [];
  lines.forEach((line, i) => {
    // Join shell `\` continuations so `gh pr \` + `create` is still seen;
    // the offender is reported at the line where the command starts.
    let cmd = line.replace(/#.*$/, '');
    for (let j = i; /\\\s*$/.test(cmd) && j + 1 < lines.length; j++) {
      cmd = cmd.replace(/\\\s*$/, ' ') + lines[j + 1].replace(/#.*$/, '');
    }
    if (i > 0 && /\\\s*$/.test(lines[i - 1].replace(/#.*$/, ''))) return; // reported at start
    if (!/\bgh\s+pr\s+create\b/.test(cmd)) return;
    // Enclosing step: this line itself when it is a list item (`- run: gh pr
    // create`), else the nearest preceding `- ` item less indented than it.
    let start = /^ *- /.test(line) ? i : -1;
    for (let j = i - 1; start < 0 && j >= 0; j--) {
      const m = lines[j].match(/^( *)- /);
      if (m && m[1].length < indentOf(line)) { start = j; break; }
    }
    if (start < 0) { out.push(`line ${i + 1} (no enclosing step)`); return; }
    const stepIndent = indentOf(lines[start]);
    let end = lines.length;
    for (let j = start + 1; j < lines.length; j++) {
      if (lines[j].trim() !== '' && indentOf(lines[j]) <= stepIndent) { end = j; break; }
    }
    const tok = lines.slice(start, end).map((l) => l.match(/^\s*GH_TOKEN:\s*(.+)$/)).find(Boolean);
    if (!tok) out.push(`line ${i + 1} (step sets no GH_TOKEN)`);
    // Fail closed on block scalars (`>-`, `|`): the value lives on later lines
    // this single-line check cannot see, so a fallback could hide there.
    else if (/^[>|]/.test(tok[1].trim())) out.push(`line ${i + 1} (GH_TOKEN block scalar unsupported)`);
    else if (isDefault(tok[1])) out.push(`line ${i + 1} (GH_TOKEN is GITHUB_TOKEN)`);
    else if (!isAllowedToken(tok[1])) out.push(`line ${i + 1} (GH_TOKEN not an allowed single expression)`);
  });
  return out;
}

function walk(dir) {
  return readdirSync(dir).flatMap((f) => {
    const p = join(dir, f);
    return statSync(p).isDirectory() ? walk(p) : [p];
  });
}

const step = (token, cmd = 'gh pr create --base main') =>
  `jobs:\n  j:\n    steps:\n      - name: x\n        env:\n${token === null ? '' : `          GH_TOKEN: ${token}\n`}        run: |\n          ${cmd}\n      - name: next\n        env:\n          GH_TOKEN: \${{ steps.app-token.outputs.token }}\n        run: echo`;

test('prCreateOffenders flags GITHUB_TOKEN and missing tokens', () => {
  assert.deepEqual(prCreateOffenders(step('${{ github.token }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ secrets.GITHUB_TOKEN }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ secrets.X || secrets.GITHUB_TOKEN }}')).length, 1);
  // Expression contexts are case-insensitive.
  assert.deepEqual(prCreateOffenders(step('${{ secrets.APP || secrets.github_token }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ GitHub.Token }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step("${{ secrets['GITHUB_TOKEN'] }}")).length, 1);
  assert.deepEqual(prCreateOffenders(step("${{ github['token'] }}")).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ github["TOKEN"] }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step("${{ secrets.APP || github['token'] }}")).length, 1);
  assert.deepEqual(prCreateOffenders(step('${GITHUB_TOKEN}')).length, 1);
  // A later step's App token must not mask a missing token in this one.
  assert.deepEqual(prCreateOffenders(step(null)).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ steps.app-token.outputs.token }}')), []);
  assert.deepEqual(prCreateOffenders(step('${{ secrets.C8CTL_PLUGIN_REPO_TOKEN }}')), []);
  // Folded / literal block scalars hide the value on the next line: fail closed.
  const fb = '${{ secrets.APP_TOKEN || secrets.GITHUB_TOKEN }}';
  for (const ind of ['>-', '>', '|', '|-']) {
    assert.deepEqual(prCreateOffenders(step(`${ind}\n            ${fb}`)).length, 1);
  }
  assert.deepEqual(prCreateOffenders(step(null, '# gh pr create in a comment')), []);
  // env indirection can resolve to the default token: fail closed.
  assert.deepEqual(prCreateOffenders(step('${{ secrets.APP_TOKEN || env.DEFAULT_TOKEN }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ env.DEFAULT_TOKEN }}')).length, 1);
  // Plain scalar wrapped onto the next line: first line is not a closed expression.
  assert.deepEqual(prCreateOffenders(step('${{ secrets.APP_TOKEN ||\n            secrets.GITHUB_TOKEN }}')).length, 1);
  // Any `||` fallback is rejected, even between non-default secrets.
  assert.deepEqual(prCreateOffenders(step('${{ secrets.A || secrets.B }}')).length, 1);
  assert.deepEqual(prCreateOffenders(step("'${{ secrets.C8CTL_PLUGIN_REPO_TOKEN }}'")), []);
  // Shell line continuation splitting `gh pr` from `create`.
  assert.deepEqual(prCreateOffenders(step(null, 'gh pr \\\n          create --base main')).length, 1);
  assert.deepEqual(prCreateOffenders(step('${{ steps.app-token.outputs.token }}', 'gh pr \\\n          create --base main')), []);
  // Inline list-item run step: the `- run:` line is itself the enclosing step.
  const inline = (tok) =>
    `jobs:\n  j:\n    steps:\n      - run: gh pr create --base main\n        env:\n          GH_TOKEN: ${tok}\n      - name: next\n        env:\n          GH_TOKEN: \${{ steps.app-token.outputs.token }}\n        run: echo`;
  assert.deepEqual(prCreateOffenders(inline('${{ steps.app-token.outputs.token }}')), []);
  assert.deepEqual(prCreateOffenders(inline('${{ github.token }}')).length, 1);
});

test('no workflow or action runs `gh pr create` with GITHUB_TOKEN', () => {
  const offenders = walk(join(root, '.github'))
    .filter((p) => /\.ya?ml$/.test(p))
    .flatMap((p) => prCreateOffenders(readFileSync(p, 'utf8')).map((l) => `${relative(root, p)} ${l}`));
  assert.deepEqual(offenders, []);
});

// actions/create-github-app-token@v2 runs on Node 20, which the runner forces
// onto Node 24 with a deprecation annotation (#1928). v3 is the first major
// declaring `using: node24`; its `token` output is what GH_TOKEN reads above.
test('every create-github-app-token use is a Node 24 major (>= v3)', () => {
  const stale = walk(join(root, '.github'))
    .filter((p) => /\.ya?ml$/.test(p))
    .flatMap((p) =>
      [...readFileSync(p, 'utf8').matchAll(/actions\/create-github-app-token@(\S+)(?:[ \t]*#[ \t]*(\S+))?/g)]
        // A SHA pin (#2286) names its version in the trailing `# vN` comment.
        .map((m) => (/^[0-9a-f]{40}$/.test(m[1]) && m[2] ? m[2] : m[1]))
        .filter((ref) => !(/^v(\d+)/.test(ref) && Number(ref.match(/^v(\d+)/)[1]) >= 3))
        .map((ref) => `${relative(root, p)} @${ref}`),
    );
  assert.deepEqual(stale, []);
});
