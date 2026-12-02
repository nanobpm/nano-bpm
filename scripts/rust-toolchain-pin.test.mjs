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
export function drift(yaml, channel) {
  const lines = yaml.split('\n');
  const bad = [];
  lines.forEach((line, i) => {
    const raw = line.match(/dtolnay\/rust-toolchain@([^\s#]+)(?:\s*#\s*(\S+))?/);
    if (!raw) return;
    // A SHA-pinned use (#2286) names its ref in the trailing `# <ref>` comment;
    // the comment is then the ref this guard checks.
    const shaPinned = /^[0-9a-f]{40}$/.test(raw[1]);
    const m = [raw[0], shaPinned && raw[2] ? raw[2] : raw[1]];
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
    // The comment is only documentation: the commit behind a per-version SHA
    // hard-codes its own toolchain, so a SHA pin must state the pinned
    // toolchain as an explicit input, which is what actually gets installed.
    if (shaPinned && m[1] !== 'master') {
      if (input === channel) return;
      bad.push(`line ${i + 1}: SHA-pinned @${m[1]} must set toolchain: ${channel} (got ${input ?? 'none'})`);
      return;
    }
    if (m[1] === channel) {
      if (input === undefined || input === channel) return;
      bad.push(`line ${i + 1}: @${m[1]} overridden by toolchain: ${input}`);
      return;
    }
    if (m[1] === 'master' && input && /^nightly-\d{4}-\d{2}-\d{2}$/.test(input)) return;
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
  // A SHA pin is checked through its trailing `# <ref>` comment (#2286).
  const sha = 'df2a88e9fe4098bad09cb42c3dec7187f15861fc';
  const w = '\n    with:\n      toolchain: ';
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha} # 1.98.1${w}1.98.1`, '1.98.1'), []);
  // The comment is not trusted: a stale commit relabelled with the new version
  // still fails without the explicit input (#2292 review).
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha} # 1.98.1`, '1.98.1'), [
    'line 1: SHA-pinned @1.98.1 must set toolchain: 1.98.1 (got none)',
  ]);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha} # 1.98.1${w}1.97.0`, '1.98.1'), [
    'line 1: SHA-pinned @1.98.1 must set toolchain: 1.98.1 (got 1.97.0)',
  ]);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha} # stable`, '1.98.1'), [
    'line 1: SHA-pinned @stable must set toolchain: 1.98.1 (got none)',
  ]);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha}${w}1.98.1`, '1.98.1'), []);
  assert.deepEqual(drift(`  - uses: dtolnay/rust-toolchain@${sha} # master${w}nightly-2026-06-26`, '1.98.1'), []);
  // A `uses:` under `- name:` still sees its own `with:` block.
  assert.deepEqual(
    drift(`  - name: x\n    uses: dtolnay/rust-toolchain@${sha} # 1.98.1\n    with:\n      toolchain: 1.98.1`, '1.98.1'),
    [],
  );
  // The next step's input is not attributed to this one.
  assert.deepEqual(
    drift('  - uses: dtolnay/rust-toolchain@1.98.1\n  - uses: other@v1\n    with:\n      toolchain: stable', '1.98.1'),
    [],
  );
});
