// Guard: every CI/release workflow installs the ONE Rust toolchain pinned in
// rust-toolchain.toml. An unpinned `dtolnay/rust-toolchain@stable` let Rust
// 1.99.0 land unannounced and break clippy (double_must_use, #1313) and the
// zig armv6 release link (`__aeabi_uread4`, v0.0.26) on the same day.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { dirname, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

/** The pinned channel from the single source of truth. */
export function pinnedChannel(toml) {
  const m = toml.match(/^\s*channel\s*=\s*"([^"]+)"/m);
  assert.ok(m, 'rust-toolchain.toml must declare a channel');
  return m[1];
}

/**
 * Every `dtolnay/rust-toolchain@<ref>` use whose ref is not the pin. The only
 * allowed exception is `@master` with an explicit pinned `nightly-YYYY-MM-DD`
 * toolchain input (the rustfmt job, pinned via FMT_TOOLCHAIN).
 */
/**
 * Every dtolnay/rust-toolchain commit a workflow may SHA-pin, with the branch
 * it was resolved from. A version-branch commit (`1.99.0`) has no `toolchain`
 * input: it hard-codes its own version and ignores any `with: toolchain:`, so
 * neither the `# <ref>` comment nor the input proves what gets installed — only
 * the commit does (#2292 review). Add an entry only after verifying it with
 * `gh api repos/dtolnay/rust-toolchain/commits/<ref> --jq .sha`.
 */
export const DTOLNAY_SHAS = {
  df2a88e9fe4098bad09cb42c3dec7187f15861fc: 'master',
  d915a31d3cb64096b97269d1c7dd6373c82e7d31: 'master',
};

export function drift(yaml, channel, shas = DTOLNAY_SHAS) {
  const lines = yaml.split('\n');
  const bad = [];
  lines.forEach((line, i) => {
    const raw = line.match(/dtolnay\/rust-toolchain@([^\s#]+)(?:\s*#\s*(\S+))?/);
    if (!raw) return;
    // A SHA-pinned use (#2286) resolves to its ref through the verified
    // registry; the trailing `# <ref>` comment must agree with it.
    const shaPinned = /^[0-9a-f]{40}$/.test(raw[1]);
    if (shaPinned) {
      const known = Object.hasOwn(shas, raw[1]) ? shas[raw[1]] : undefined;
      if (known === undefined) {
        bad.push(`line ${i + 1}: unverified SHA @${raw[1]} (add it to DTOLNAY_SHAS)`);
        return;
      }
      if (raw[2] !== known) {
        bad.push(`line ${i + 1}: SHA @${raw[1]} is ${known}, comment says ${raw[2] ?? 'nothing'}`);
        return;
      }
    }
    const m = [raw[0], shaPinned ? shas[raw[1]] : raw[1]];
    // The step's explicit `toolchain:` input overrides the action ref, so it
    // must be inspected too. The step spans the following lines that are
    // indented deeper than its `- ` list marker.
    // A `uses:` that is not itself the `- ` line (e.g. after `- name:`) belongs
    // to the nearest preceding list item indented less than it.
    let indent = line.search(/\S/);
    if (!/^\s*-\s/.test(line)) {
      for (let j = i - 1; j >= 0; j--) {
        const k = lines[j].search(/\S/);
        if (k >= 0 && k < indent && /^\s*-\s/.test(lines[j])) {
          indent = k;
          break;
        }
      }
    }
    const step = [];
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      if (l.trim() === '') continue;
      if (l.search(/\S/) <= indent) break;
      step.push(l);
    }
    const input = step.join('\n').match(/^\s*toolchain:\s*['"]?([^'"\s#]+)/m)?.[1];
    if (m[1] === channel) {
      if (input === undefined || input === channel) return;
      bad.push(`line ${i + 1}: @${m[1]} overridden by toolchain: ${input}`);
      return;
    }
    if (m[1] === 'master' && input && /^nightly-\d{4}-\d{2}-\d{2}$/.test(input)) return;
    // A master SHA pin installs exactly its explicit `toolchain:` input, so the
    // pinned stable channel is allowed there (#2292 review). A bare `@master`
    // ref still moves, so it only qualifies when SHA-pinned.
    if (shaPinned && m[1] === 'master' && input === channel) return;
    bad.push(`line ${i + 1}: @${m[1]}`);
  });
  return bad;
}

test('pinned channel is an exact stable version, not a moving channel', () => {
  const channel = pinnedChannel(readFileSync(join(root, 'rust-toolchain.toml'), 'utf8'));
  assert.match(channel, /^\d+\.\d+\.\d+$/);
});

/**
 * Every workflow file, plus every composite action (`.github/actions/<name>/
 * action.yml`): a toolchain install inside a composite action runs in the
 * calling job just like an inline step, so it must not escape the pin.
 */
export function ciYamlFiles() {
  const workflows = join(root, '.github', 'workflows');
  const actions = join(root, '.github', 'actions');
  return [
    ...readdirSync(workflows)
      .filter((f) => /\.ya?ml$/.test(f))
      .map((f) => join(workflows, f)),
    ...readdirSync(actions, { withFileTypes: true })
      .filter((d) => d.isDirectory())
      .flatMap((d) => ['action.yml', 'action.yaml'].map((f) => join(actions, d.name, f)))
      .filter((f) => existsSync(f)),
  ];
}

test('every workflow and composite action installs the pinned toolchain', () => {
  const channel = pinnedChannel(readFileSync(join(root, 'rust-toolchain.toml'), 'utf8'));
  const offenders = ciYamlFiles().flatMap((f) =>
    drift(readFileSync(f, 'utf8'), channel).map((d) => `${relative(root, f)} ${d}`),
  );
  assert.deepEqual(offenders, [], `workflows/actions must use dtolnay/rust-toolchain@${channel}`);
});

test('composite actions are in scope of the pin guard', () => {
  const files = ciYamlFiles().map((f) => relative(root, f));
  assert.ok(files.includes(join('.github', 'actions', 'engine-wasm-pkg', 'action.yml')), files.join('\n'));
});

test('drift detector rejects @stable and unpinned @master, allows a pinned nightly', () => {
  assert.deepEqual(drift('  - uses: dtolnay/rust-toolchain@stable', '1.98.1'), ['line 1: @stable']);
  assert.deepEqual(drift('  - uses: dtolnay/rust-toolchain@master\n    with:\n      toolchain: stable', '1.98.1'), ['line 1: @master']);
  assert.deepEqual(drift('  - uses: dtolnay/rust-toolchain@master\n    with:\n      toolchain: nightly-2026-06-26', '1.98.1'), []);
  assert.deepEqual(drift('  - uses: dtolnay/rust-toolchain@1.98.1', '1.98.1'), []);
  assert.deepEqual(
    drift('  - uses: dtolnay/rust-toolchain@1.98.1\n    with:\n      targets: wasm32-unknown-unknown', '1.98.1'),
    [],
  );
  // An explicit input overrides the pinned ref (#1318 review).
  assert.deepEqual(
    drift('  - uses: dtolnay/rust-toolchain@1.98.1\n    with:\n      toolchain: stable', '1.98.1'),
    ['line 1: @1.98.1 overridden by toolchain: stable'],
  );
  // A SHA pin resolves through the verified registry, not its comment or input
  // (#2292 review): a version-branch commit ignores `with: toolchain:`.
  const v = 'a'.repeat(40);
  const master = 'b'.repeat(40);
  const reg = { [v]: '1.98.1', [master]: 'master' };
  const w = '\n    with:\n      toolchain: ';
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${v} # 1.98.1`, '1.98.1', reg), []);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${v} # 1.98.1${w}1.98.1`, '1.98.1', reg), []);
  // A commit for another version passes neither by relabelling nor by input.
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${v} # 1.98.1`, '1.99.0', reg), ['line 1: @1.98.1']);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${v} # 1.99.0${w}1.99.0`, '1.99.0', reg), [
    `line 1: SHA @${v} is 1.98.1, comment says 1.99.0`,
  ]);
  const unknown = 'c'.repeat(40);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${unknown} # 1.98.1${w}1.98.1`, '1.98.1', reg), [
    `line 1: unverified SHA @${unknown} (add it to DTOLNAY_SHAS)`,
  ]);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${v}${w}1.98.1`, '1.98.1', reg), [
    `line 1: SHA @${v} is 1.98.1, comment says nothing`,
  ]);
  // The master commit needs a pinned nightly input; a stable input is rejected.
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${master} # master${w}nightly-2026-06-26`, '1.98.1', reg), []);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${master} # master${w}stable`, '1.98.1', reg), ['line 1: @master']);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${master} # master`, '1.98.1', reg), ['line 1: @master']);
  // A master SHA pin with the pinned stable input is the canonical stable install;
  // another stable version, or an unpinned @master, is not.
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${master} # master${w}1.98.1`, '1.98.1', reg), []);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${master} # master${w}1.97.0`, '1.98.1', reg), ['line 1: @master']);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@master${w}1.98.1`, '1.98.1'), ['line 1: @master']);
  // A `uses:` under `- name:` still sees its own `with:` block.
  assert.deepEqual(
    drift(`  - name: x\n    uses: dtolnay/rust-toolchain@${master} # master\n    with:\n      toolchain: stable`, '1.98.1', reg),
    ['line 2: @master'],
  );
  // The next step's input is not attributed to this one.
  assert.deepEqual(
    drift('  - uses: dtolnay/rust-toolchain@1.98.1\n  - uses: other@v1\n    with:\n      toolchain: stable', '1.98.1'),
    [],
  );
});
