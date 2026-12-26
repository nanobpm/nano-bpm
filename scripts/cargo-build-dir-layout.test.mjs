// Guard (#2540): cargo's build directory layout is not a stable interface.
// Cargo 1.100 moved build-script output from `build/<crate>-<hash>/` to
// `build/<crate>/<hash>/`, and the jemalloc self-heal in scripts/cross-build.sh,
// which globbed only the old layout, silently became a no-op. A glob over a
// layout that does not exist matches nothing and fails no step, so this class
// of breakage is invisible without a guard.
//
// Rule: any tracked script, workflow or Makefile that globs a build-script
// directory in the old `build/<crate>-*` form must also glob the new
// `build/<crate>/*` form (or, better, locate artifacts via cargo's JSON
// messages instead of the directory layout).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

/** Crate names globbed in the old layout without a matching new-layout glob. */
export function layoutDrift(text) {
  const old = new Set();
  for (const m of text.matchAll(/\bbuild\/([A-Za-z0-9_]+(?:-[A-Za-z0-9_]+)*)-\*/g)) old.add(m[1]);
  return [...old].filter((crate) => !text.includes(`build/${crate}/*`)).sort();
}

test('detector flags an old-layout-only glob and accepts a dual glob', () => {
  assert.deepEqual(layoutDrift('for a in t/release/build/tikv-jemalloc-sys-*/out/x; do'), ['tikv-jemalloc-sys']);
  assert.deepEqual(
    layoutDrift('t/release/build/tikv-jemalloc-sys-*/out/x\nt/release/build/tikv-jemalloc-sys/*/out/x'),
    [],
  );
  assert.deepEqual(layoutDrift('cargo build --release'), []);
});

test('no tracked script or workflow depends on only the pre-1.100 cargo build-dir layout', () => {
  const files = execFileSync('git', ['ls-files', 'scripts', '.github', 'Makefile', 'formal', 'load-testing'], {
    cwd: root,
    encoding: 'utf8',
  })
    .split('\n')
    .filter((f) => /\.(sh|mjs|js|ya?ml|py)$|(^|\/)Makefile$/.test(f) && !f.endsWith('cargo-build-dir-layout.test.mjs'));
  const bad = [];
  for (const f of files) {
    const drift = layoutDrift(readFileSync(join(root, f), 'utf8'));
    if (drift.length) bad.push(`${f}: ${drift.join(', ')}`);
  }
  assert.deepEqual(bad, [], 'glob the new `build/<crate>/*` layout too (cargo >= 1.100)');
});
