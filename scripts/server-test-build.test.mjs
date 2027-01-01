// Guards `make server-test-build` (#5236): the gateway crate's binary and its
// unit-test binary need about 6 and 9 GB of rustc memory, so the target compiles
// them in separate cargo commands. That only helps while the later commands reuse the
// earlier ones' output instead of building the plain binary again.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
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

// A checkout path with a space (#1716). GNU make splits targets and prerequisites
// at whitespace, so every file the rules name must be relative to the checkout.
function spacedCheckout(t) {
  const parent = mkdtempSync(path.join(tmpdir(), 'nano-spaced-'));
  t.after(() => rmSync(parent, { recursive: true, force: true }));
  const root = path.join(parent, 'checkout with space');
  const put = (rel, text, mode = 0o644) => {
    mkdirSync(path.dirname(path.join(root, rel)), { recursive: true });
    writeFileSync(path.join(root, rel), text, { mode });
  };
  const script = '#!/usr/bin/env bash\n';
  put('Makefile', read('Makefile'));
  put('spec/rest-api.yaml', '');
  put('spec-patches/patches.yaml', '');
  put('spec-console/console-api.yaml', '');
  put('openapi-generator-config.yaml', '');
  put('openapi-generator-config-console.yaml', '');
  put('scripts/lib-openapi-generator.sh', script);
  put('scripts/gen-stub-server.py', '');
  put('scripts/gen-response-contract.py', '');
  put('scripts/wasm-cc-env.sh', script, 0o755);
  put('scripts/generate-console.sh', `${script}echo '# gen' > generated-console/Cargo.toml\n`, 0o755);
  put(
    'scripts/generate.sh',
    `${script}echo generate >> calls.log
echo '# gen' > generated/Cargo.toml
echo 'impl X for ServerImpl {}' > server/src/stub_impls.rs
echo '{}' > server/src/response_contract_schema.json
`,
    0o755,
  );
  put('bin/cargo', `${script}echo "$(basename "$PWD"): cargo $*" >> ../calls.log\n`, 0o755);
  mkdirSync(path.join(root, 'server/src'), { recursive: true });
  mkdirSync(path.join(root, 'generated'));
  mkdirSync(path.join(root, 'generated-console'));
  const env = { ...process.env, HOME: parent, PATH: `${path.join(root, 'bin')}:${process.env.PATH}` };
  for (const name of ['MAKEFLAGS', 'MFLAGS', 'MAKELEVEL', 'CARGO_TARGET_DIR']) delete env[name];
  return {
    root,
    run: (cmd, ...args) => spawnSync(cmd, args, { cwd: parent, env, encoding: 'utf8' }),
    takeCalls: () => {
      const log = path.join(root, 'calls.log');
      if (!existsSync(log)) return [];
      const calls = readFileSync(log, 'utf8').trim().split('\n');
      rmSync(log);
      return calls;
    },
  };
}

const STAGES = [
  'server: cargo nextest run --workspace --test * --no-run',
  'server: cargo nextest run --workspace --lib --no-run',
  'server: cargo nextest run --workspace --no-run',
];

test('server-test-build generates missing or stale code, then compiles, in a spaced checkout', (t) => {
  const { root, run, takeCalls } = spacedCheckout(t);
  const build = () => {
    const r = run('make', '-C', root, 'server-test-build');
    assert.equal(r.status, 0, r.stderr);
    return takeCalls();
  };
  assert.deepEqual(build(), ['generate', ...STAGES], 'fresh checkout');
  assert.deepEqual(build(), STAGES, 'generated code is current');
  const later = new Date(Date.now() + 60_000);
  utimesSync(path.join(root, 'spec/rest-api.yaml'), later, later);
  assert.equal(build()[0], 'generate', 'the spec is newer than the generated code');
});

test('every target that needs generated code resolves in a spaced checkout', (t) => {
  const { root, run } = spacedCheckout(t);
  assert.equal(run('make', '-C', root, 'server-test-build').status, 0);
  const targets = [
    ...read('Makefile').matchAll(
      /^([\w-]+):.*\$\((?:GENERATED_DIR|CONSOLE_GENERATED_DIR|STUB_IMPLS|RESPONSE_CONTRACT|CROSS_PREREQS)\)/gm,
    ),
  ].map((m) => m[1]);
  assert.ok(targets.includes('build') && targets.includes('cross'), `found only: ${targets}`);
  for (const target of targets) {
    const r = run('make', '-C', root, '-n', target, 'TARGET=x86_64-unknown-linux-gnu');
    assert.equal(r.status, 0, `make ${target}: ${r.stderr}`);
  }
});

test('the command new-worktree.sh prints works for a spaced worktree', (t) => {
  const { root, run, takeCalls } = spacedCheckout(t);
  const line = read('scripts/new-worktree.sh').split('\n').find((l) => /^(echo|printf) .*server-test-build/.test(l));
  assert.ok(line, 'new-worktree.sh no longer prints the build command');
  const printed = run('bash', '-c', `wt=$1; ${line}`, 'bash', root);
  const r = run('bash', '-c', printed.stdout);
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(takeCalls().slice(-3), STAGES);
});
