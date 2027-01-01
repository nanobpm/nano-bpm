// Guards `make server-test-build` (#5236): the gateway crate's binary and its
// unit-test binary need about 6 and 9 GB of rustc memory, so the target compiles
// them in separate cargo commands. That only helps while the later commands reuse the
// earlier ones' output instead of building the plain binary again.
import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const read = (rel) => readFileSync(path.join(ROOT, rel), 'utf8');

/** The lines of `[name]` in a TOML file, comments dropped. */
function tomlSection(text, name) {
  const lines = text.split('\n');
  const start = lines.indexOf(`[${name}]`);
  if (start === -1) return [];
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((l) => l.startsWith('['));
  return (end === -1 ? rest : rest.slice(0, end)).filter((l) => !l.startsWith('#'));
}

test('server-test compiles the plain gateway binary before its unit tests', () => {
  const makefile = read('Makefile');
  const recipe = makefile.match(/^server-test-build:.*\n((?:\t.*\n)+)/m)?.[1] ?? '';
  const steps = recipe
    .trim()
    .split('\n')
    .map((l) => l.replace(/^.*&& /, ''));
  assert.deepEqual(steps, [
    "cargo nextest run --workspace --test '*' --no-run",
    'cargo nextest run --workspace --lib --no-run',
    'cargo nextest run --workspace --no-run',
  ]);
  assert.match(makefile, /^server-test: server-test-build\b/m);
});

// Cargo drops the debuginfo of an implicit-profile build dependency unless the
// same command also builds it as a normal library. Its fingerprint then depends
// on the target selection, and every crate whose build script uses it (the
// gateway included) is rebuilt by the next step.
test('first-party build dependencies state their dev debuginfo explicitly', () => {
  const server = read('server/Cargo.toml');
  const manifests = [
    'server/Cargo.toml',
    ...readdirSync(path.join(ROOT, 'server/crates')).map((c) => `server/crates/${c}/Cargo.toml`),
  ];
  const buildDeps = new Set();
  for (const manifest of manifests) {
    for (const line of tomlSection(read(manifest), 'build-dependencies')) {
      const dep = line.match(/^([\w-]+)\s*=.*\bpath\s*=/);
      if (dep) buildDeps.add(dep[1]);
    }
  }
  assert.ok(buildDeps.size > 0, 'no first-party build dependency found: is the parser stale?');
  for (const dep of buildDeps) {
    assert.ok(
      tomlSection(server, `profile.dev.package.${dep}`).some((l) => /^debug\s*=/.test(l)),
      `server/Cargo.toml needs [profile.dev.package.${dep}] with an explicit \`debug\` (see nano-version-stamp there)`,
    );
  }
});
