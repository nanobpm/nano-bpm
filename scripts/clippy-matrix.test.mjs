// Guard (#1368): the Clippy -D warnings gate (which enforces the #1357
// unwrap_used/expect_used denies) must compile EVERY production code path.
// scripts/clippy-matrix.json is the single source of truth for the
// permutations; this test fails when a production crate, a declared cargo
// feature, or a #[cfg]/#[cfg_attr] predicate (feature x target_arch x target_os,
// including not(...)) is compiled by no matrix entry, when a feature that gates
// code is off in no entry (#4807) — or when ci.yml drifts
// from the matrix (raw `cargo clippy`, an entry whose job is not a required
// check, or a job that never invokes its entries).
import { execFileSync } from 'node:child_process';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, readFileSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  ROOT,
  cfgPredicates,
  clippyArgs,
  coverageGaps,
  entryEnv,
  fileGates,
  isMain,
  loadMatrix,
  reachable,
  requiredCheckNames,
  isRequiredJob,
  parseJobs,
} from './clippy-matrix.mjs';

const LIVE = loadMatrix();
const workflow = readFileSync(join(ROOT, '.github', 'workflows', 'ci.yml'), 'utf8');

test('the live matrix covers every production crate, feature and cfg, and ci.yml runs it', () => {
  assert.deepEqual(coverageGaps({ workflow, requiredJobNames: requiredCheckNames() }), []);
});

test('every entry denies warnings and is runnable', () => {
  for (const e of loadMatrix().entries) {
    const args = clippyArgs(e);
    assert.deepEqual(args.slice(-3), ['--', '-D', 'warnings'], e.id);
    assert.ok(e.why, `entry ${e.id} documents why it exists`);
    // An MSVC target cannot build its C build scripts (ring, …) on the Linux
    // runner without the Windows CRT/SDK headers cargo-xwin supplies (#1372).
    if (/-windows-msvc$/.test(e.target)) assert.equal(e.xwin, true, `${e.id}: MSVC entries must set xwin`);
    assert.equal(args[0], e.xwin ? 'xwin' : 'clippy', e.id);
  }
});

test('xwin entries run `cargo xwin clippy --target <msvc>`', () => {
  const args = clippyArgs({ id: 'w', xwin: true, scope: 'all-targets', target: 'x86_64-pc-windows-msvc' });
  assert.deepEqual(args.slice(0, 5), ['xwin', 'clippy', '--all-targets', '--target', 'x86_64-pc-windows-msvc']);
});

test('the live matrix lints Windows-only code (no #1372 freeze left)', () => {
  // cfg(windows) / not(unix) code is compiled by a Windows-target entry in
  // every crate that ships Windows binaries, so it can no longer rot unseen.
  for (const dir of ['server', 'read-model']) {
    assert.ok(
      loadMatrix().entries.some((e) => e.dir === dir && e.target === 'x86_64-pc-windows-msvc'),
      `${dir} has a Windows clippy entry`,
    );
  }
  assert.deepEqual(loadMatrix().unlintedCfg.filter((u) => u.trackedIn === '#1372'), []);
});

// --- fixture repo: proves the guard goes RED on each uncovered surface -----

const LINTS = '[lints.clippy]\nunwrap_used = "deny"\nexpect_used = "deny"\n';

function fixture({ cargo, lib, entries, extra = {} }) {
  const root = mkdtempSync(join(tmpdir(), 'clippy-matrix-'));
  const put = (p, text) => {
    mkdirSync(dirname(join(root, p)), { recursive: true });
    writeFileSync(join(root, p), text);
  };
  put('demo/Cargo.toml', `[package]\nname = "demo"\n\n${cargo}\n${LINTS}`);
  put('demo/src/lib.rs', lib);
  put(
    'scripts/clippy-matrix.json',
    JSON.stringify({
      // Derived from the live matrix (no second copy of the target model to drift).
      hostCfg: LIVE.hostCfg,
      targets: LIVE.targets,
      entries: entries.map((e, i) => ({ id: `e${i}`, job: 'j', dir: 'demo', target: 'host', scope: 'all-targets', features: [], ...e })),
      excludedCrates: {},
      ...extra,
    }),
  );
  return root;
}

const gaps = (root) => coverageGaps({ root });

test('RED: a crate no entry lints', () => {
  const root = fixture({ cargo: '', lib: '', entries: [] });
  writeFileSync(join(root, 'scripts/clippy-matrix.json'), JSON.stringify({ ...loadMatrix(root), entries: [] }));
  assert.match(gaps(root).join('\n'), /crate demo is linted by no clippy-matrix entry/);
});

test('RED→GREEN: a declared feature no entry enables', () => {
  const cargo = '[features]\nextra = []\n';
  assert.match(gaps(fixture({ cargo, lib: '', entries: [{}] })).join('\n'), /feature "extra" is enabled by no/);
  assert.deepEqual(gaps(fixture({ cargo, lib: '', entries: [{ features: ['extra'] }] })), []);
});

test('RED→GREEN: not(feature) code when every entry enables the feature (default)', () => {
  const cargo = '[features]\ndefault = ["native"]\nnative = []\n';
  const lib = '#[cfg(not(feature = "native"))]\nfn fallback() {}\n';
  assert.match(gaps(fixture({ cargo, lib, entries: [{}] })).join('\n'), /not\(feature = "native"\)/);
  assert.deepEqual(gaps(fixture({ cargo, lib, entries: [{}, { noDefaultFeatures: true }] })), []);
});

test('RED→GREEN: a feature x target_arch combination (all(feature, wasm32))', () => {
  const cargo = '[features]\nrm = []\n';
  const lib = '#[cfg(all(feature = "rm", target_arch = "wasm32"))]\nfn w() {}\n';
  const host = { features: ['rm'] };
  const wasmOff = { target: 'wasm32-unknown-unknown' };
  assert.match(gaps(fixture({ cargo, lib, entries: [host, wasmOff] })).join('\n'), /target_arch = "wasm32"/);
  assert.deepEqual(gaps(fixture({ cargo, lib, entries: [host, wasmOff, { ...wasmOff, features: ['rm'] }] })), []);
});

test('RED: platform-only code (target_os / windows) the Linux runner never compiles', () => {
  const lib = '#[cfg(target_os = "macos")]\nfn m() {}\n#[cfg(windows)]\nfn w() {}\n';
  const out = gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n');
  assert.match(out, /target_os = "macos"/);
  assert.match(out, /cfg\(windows\)/);
});

test('RED→GREEN: cfg(windows) code is covered by a Windows-target entry', () => {
  const lib = '#[cfg(windows)]\nfn w() {}\n#[cfg(not(unix))]\nfn n() {}\n';
  assert.match(gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n'), /cfg\(windows\)/);
  assert.deepEqual(gaps(fixture({ cargo: '', lib, entries: [{}, { target: 'x86_64-pc-windows-msvc', xwin: true }] })), []);
});

test('RED: unmodelled cfg keys fail closed (target_env, target_vendor, custom --cfg)', () => {
  const lib =
    '#[cfg(target_env = "msvc")]\nfn a() {}\n#[cfg(target_vendor = "apple")]\nfn b() {}\n#[cfg(nano_custom)]\nfn c() {}\n';
  const out = gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n');
  assert.match(out, /target_env = "msvc"/);
  assert.match(out, /target_vendor = "apple"/);
  assert.match(out, /cfg\(nano_custom\)/);
  // Genuinely free atoms stay reachable; modelled host keys evaluate.
  const ok = '#[cfg(debug_assertions)]\nfn d() {}\n#[cfg(target_env = "gnu")]\nfn e() {}\n#[cfg(target_pointer_width = "64")]\nfn f() {}\n';
  assert.deepEqual(gaps(fixture({ cargo: '', lib: ok, entries: [{}] })), []);
});

test('RED: cfg attributes not first on their line are still seen', () => {
  const lib = '#[inline] #[cfg(windows)] fn f() {}\nstruct S { #[cfg(target_os = "macos")] x: u8 }\n';
  const out = gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n');
  assert.match(out, /cfg\(windows\)/);
  assert.match(out, /target_os = "macos"/);
  const ignored = 'const S: &str = "#[cfg(windows)]"; /* #[cfg(windows)] */ // #[cfg(windows)]\n';
  assert.deepEqual(cfgPredicates(ignored), []);
});

test('RED: a char / byte-char literal holding a quote does not hide later cfgs', () => {
  for (const lit of [`'"'`, `b'"'`, `'\\''`, `b'\\"'`]) {
    const src = `const Q: char = ${lit};\n#[cfg(windows)]\nfn f<'a>(x: &'a str) {}\n`;
    assert.deepEqual(cfgPredicates(src), ['windows'], lit);
  }
  const lib = `const Q: char = '"';\n#[cfg(windows)]\nfn f() {}\n`;
  assert.match(gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n'), /cfg\(windows\)/);
});

test('RED: release-only and rustdoc-only code is not counted as linted', () => {
  const lib = '#[cfg(not(debug_assertions))]\nfn a() {}\n#[cfg(doc)]\nfn b() {}\n';
  const out = gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n');
  assert.match(out, /not\(debug_assertions\)/);
  assert.match(out, /cfg\(doc\)/);
});

test('RED: stacked cfgs and enclosing gated modules are evaluated together', () => {
  const cargo = '[features]\nrm = []\n';
  const entries = [{ features: ['rm'] }, { target: 'wasm32-unknown-unknown' }];
  const forms = {
    stacked: '#[cfg(feature = "rm")]\n#[cfg(target_arch = "wasm32")]\nfn f() {}\n',
    inlineMod: '#[cfg(feature = "rm")]\nmod m {\n    #[cfg(target_arch = "wasm32")]\n    fn f(a: u8, b: [u8; 2]) {}\n}\n',
    innerAttr: 'mod m {\n    #![cfg(feature = "rm")]\n    #[cfg(target_arch = "wasm32")]\n    fn f() {}\n}\n',
    genericImpl: '#[cfg(feature = "rm")]\nimpl<A, B> T for S<A, B> {\n    #[cfg(target_arch = "wasm32")]\n    fn f() {}\n}\n',
    genericFn: '#[cfg(feature = "rm")]\nfn g<A, B>() -> Vec<(A, B)> {\n    #[cfg(target_arch = "wasm32")]\n    let x = 1;\n}\n',
    whereClause: 'impl S {\n    #[cfg(feature = "rm")]\n    fn g<A>() where A: X, B: Y {\n        #[cfg(target_arch = "wasm32")]\n        let x = 1;\n    }\n}\n',
    fnBody: '#[cfg(feature = "rm")]\nfn g(a: u8, b: u8) {\n    #[cfg(target_arch = "wasm32")]\n    let x = 1;\n}\n',
  };
  for (const [name, lib] of Object.entries(forms)) {
    assert.match(gaps(fixture({ cargo, lib, entries })).join('\n'), /target_arch = "wasm32"/, name);
  }
  // External `#[cfg(..)] mod child;` gates the child file.
  const root = fixture({ cargo, lib: '#[cfg(feature = "rm")]\nmod child;\n', entries });
  writeFileSync(join(root, 'demo/src/child.rs'), '#[cfg(target_arch = "wasm32")]\npub fn f() {}\n');
  assert.match(gaps(root).join('\n'), /child\.rs: #\[cfg\(target_arch = "wasm32"\)\]/);
  // An UNGATED intermediate `mod grand;` keeps propagating the inherited gate.
  const deep = fixture({ cargo, lib: '#[cfg(feature = "rm")]\nmod child;\n', entries });
  writeFileSync(join(deep, 'demo/src/child.rs'), 'mod grand;\n');
  mkdirSync(join(deep, 'demo/src/child'), { recursive: true });
  writeFileSync(join(deep, 'demo/src/child/grand.rs'), '#[cfg(target_arch = "wasm32")]\npub fn f() {}\n');
  assert.match(gaps(deep).join('\n'), /grand\.rs: #\[cfg\(target_arch = "wasm32"\)\]/);
  // Siblings that end before the gated item do not leak into it.
  const ok = '#[cfg(feature = "rm")]\nfn a(x: u8) {}\n#[cfg(target_arch = "wasm32")]\nfn b() {}\n';
  assert.deepEqual(gaps(fixture({ cargo, lib: ok, entries })), []);
  // A generic field's comma does not end the field; the next field's own gate still applies alone.
  const okFields = 'struct S {\n    #[cfg(feature = "rm")]\n    a: Foo<A, B>,\n    #[cfg(target_arch = "wasm32")]\n    b: u8,\n}\n';
  assert.deepEqual(gaps(fixture({ cargo, lib: okFields, entries })), []);
});

test('RED: inline-module namespaces and #[path] modules keep their inherited gate', () => {
  const cargo = '[features]\nrm = []\n';
  const entries = [{ features: ['rm'] }, { target: 'wasm32-unknown-unknown' }];
  const child = '#[cfg(target_arch = "wasm32")]\npub fn f() {}\n';
  const inline = fixture({ cargo, lib: '#[cfg(feature = "rm")]\nmod outer {\n    mod child;\n}\n', entries });
  mkdirSync(join(inline, 'demo/src/outer'), { recursive: true });
  writeFileSync(join(inline, 'demo/src/outer/child.rs'), child);
  assert.match(gaps(inline).join('\n'), /outer\/child\.rs: #\[cfg\(target_arch = "wasm32"\)\]/);
  const pathed = fixture({ cargo, lib: '#[cfg(feature = "rm")]\n#[path = "different.rs"]\nmod child;\n', entries });
  writeFileSync(join(pathed, 'demo/src/different.rs'), child);
  assert.match(gaps(pathed).join('\n'), /different\.rs: #\[cfg\(target_arch = "wasm32"\)\]/);
});

test('RED: a --lib entry cannot cover code owned by a binary target', () => {
  const root = fixture({
    cargo: '',
    lib: 'pub fn ok() {}\n',
    entries: [{}, { target: 'wasm32-unknown-unknown', scope: 'lib' }],
  });
  mkdirSync(join(root, 'demo/src/bin'), { recursive: true });
  writeFileSync(join(root, 'demo/src/bin/tool.rs'), '#[cfg(target_arch = "wasm32")]\nfn f() {}\nfn main() {}\n');
  assert.match(gaps(root).join('\n'), /bin\/tool\.rs: #\[cfg\(target_arch = "wasm32"\)\]/);
  // The same site in the lib tree IS covered by the wasm32 --lib entry.
  const libOk = fixture({ cargo: '', lib: '#[cfg(target_arch = "wasm32")]\nfn f() {}\n', entries: [{}, { target: 'wasm32-unknown-unknown', scope: 'lib' }] });
  assert.deepEqual(gaps(libOk), []);
});

test('RED: a symlinked launch still runs main', () => {
  const dir = mkdtempSync(join(tmpdir(), 'clippy-matrix-link-'));
  const link = join(dir, 'clippy-matrix.mjs');
  symlinkSync(join(ROOT, 'scripts', 'clippy-matrix.mjs'), link);
  assert.ok(isMain(link));
  const out = execFileSync(process.execPath, [link, 'list'], { encoding: 'utf8' });
  assert.equal(out.trim().split('\n').length, LIVE.entries.length);
  assert.ok(!isMain(join(dir, 'missing.mjs')));
});

test('RED: a cfg introduced by (nested) cfg_attr gates the item', () => {
  const cargo = '[features]\nrm = []\n';
  const entries = [{ features: ['rm'] }, { target: 'wasm32-unknown-unknown' }];
  const forms = {
    direct: '#[cfg(feature = "rm")]\n#[cfg_attr(feature = "rm", cfg(target_arch = "wasm32"))]\nfn f() {}\n',
    nested: '#[cfg(feature = "rm")]\n#[cfg_attr(feature = "rm", inline, cfg_attr(unix, cfg(target_arch = "wasm32")))]\nfn f() {}\n',
    inner: 'mod m {\n    #![cfg(feature = "rm")]\n    #![cfg_attr(feature = "rm", cfg(target_arch = "wasm32"))]\n    #[cfg(unix)]\n    fn f() {}\n}\n',
  };
  for (const [name, lib] of Object.entries(forms)) {
    assert.notDeepEqual(gaps(fixture({ cargo, lib, entries })), [], name);
  }
  // An attribute-only payload still gates nothing.
  const ok = '#[cfg(feature = "rm")]\n#[cfg_attr(feature = "rm", allow(dead_code, unused))]\nfn f() {}\n';
  assert.deepEqual(gaps(fixture({ cargo, lib: ok, entries })), []);
});

test('wasm-cc-env.sh values with spaces survive both the runner and a shell recipe', () => {
  const env = { ...process.env, CC_wasm32_unknown_unknown: 'sccache clang', AR_wasm32_unknown_unknown: '/opt/my llvm/ar"x' };
  const got = entryEnv({ wasmCc: true }, ROOT, env);
  assert.equal(got.CC_wasm32_unknown_unknown, 'sccache clang');
  assert.equal(got.AR_wasm32_unknown_unknown, '/opt/my llvm/ar"x');
  // The Makefile splices the default output into a recipe via $(shell …) —
  // exercise that exact path (WASM_READ_MODEL_ENV) through make itself.
  const script = join(ROOT, 'scripts', 'wasm-cc-env.sh');
  const mk = `E = $(shell "${script}")\nall:\n\t@$(E) sh -c 'printf "%s\\n" "$$CC_wasm32_unknown_unknown" "$$AR_wasm32_unknown_unknown"'\n`;
  const out = execFileSync('make', ['-s', '-f', '-'], { env, input: mk, encoding: 'utf8' });
  assert.equal(out, 'sccache clang\n/opt/my llvm/ar"x\n');
});

test('RED→GREEN: a dependency-forced feature is on in every run that links it', () => {
  const root = fixture({ cargo: '', lib: '', entries: [] });
  const put = (p, t) => {
    mkdirSync(dirname(join(root, p)), { recursive: true });
    writeFileSync(join(root, p), t);
  };
  put('demo/Cargo.toml', '[workspace]\nmembers = ["crates/*"]\n');
  put('demo/crates/a/Cargo.toml', `[package]\nname = "a"\n\n[dependencies]\nb = { path = "../b", features = ["x"] }\n\n${LINTS}`);
  put('demo/crates/a/src/lib.rs', '');
  put('demo/crates/b/Cargo.toml', `[package]\nname = "b"\n\n[features]\nx = []\n\n${LINTS}`);
  put('demo/crates/b/src/lib.rs', '#[cfg(not(feature = "x"))]\nfn off() {}\n');
  const withEntries = (entries) => {
    const m = JSON.parse(readFileSync(join(root, 'scripts/clippy-matrix.json'), 'utf8'));
    writeFileSync(join(root, 'scripts/clippy-matrix.json'), JSON.stringify({ ...m, entries }));
    return gaps(root).join('\n');
  };
  const ws = { id: 'ws', job: 'j', dir: 'demo', workspace: true, target: 'host', scope: 'all-targets', features: [] };
  assert.match(withEntries([ws]), /crates\/b\/src\/lib\.rs: #\[cfg\(not\(feature = "x"\)\)\]/);
  const isolated = { ...ws, id: 'b', dir: 'demo/crates/b', workspace: false };
  assert.equal(withEntries([ws, isolated]), '');
});

test('RED→GREEN: a feature that gates code must also be linted OFF, after dev-dependency unification (#4807)', () => {
  // The nano-server-raft shape: only `any(test, feature)` sites, so every #[cfg]
  // site is compiled, yet the feature-off (production) build is never linted.
  const mk = (lib, entries) => {
    const root = fixture({ cargo: '', lib: '', entries });
    const put = (p, t) => {
      mkdirSync(dirname(join(root, p)), { recursive: true });
      writeFileSync(join(root, p), t);
    };
    put('demo/Cargo.toml', '[workspace]\nmembers = ["crates/*"]\n');
    put('demo/crates/a/Cargo.toml', `[package]\nname = "a"\n\n[dev-dependencies]\nb = { path = "../b", features = ["hooks"] }\n\n${LINTS}`);
    put('demo/crates/a/src/lib.rs', '');
    put('demo/crates/b/Cargo.toml', `[package]\nname = "b"\n\n[features]\nhooks = []\n\n${LINTS}`);
    put('demo/crates/b/src/lib.rs', lib);
    return gaps(root);
  };
  const gated = 'pub fn f(x: bool) {\n    if x {\n        return;\n    }\n    #[cfg(any(test, feature = "hooks"))]\n    { g(); }\n}\n';
  const ws = { workspace: true };
  const red = mk(gated, [ws]);
  assert.equal(red.length, 1);
  assert.match(red[0], /crates\/b: feature "hooks" gates code but is on in every clippy-matrix entry/);
  assert.deepEqual(mk(gated, [ws, { dir: 'demo/crates/b' }]), []);
  // A feature no code is gated on (a pure dependency forward) has no off variant to lint.
  assert.deepEqual(mk('// feature = "hooks"\npub fn f() {}\n', [ws]), []);
  // Nor does cfg text in a literal, or a plain binding named `feature`, gate anything.
  for (const lib of [
    'pub const S: &str = r#"#[cfg(feature = "hooks")]"#;\n',
    'pub const S: &str = "#[cfg(feature = \\"hooks\\")]";\n',
    '#[cfg_attr(test, doc = r#"cfg(feature = "hooks")"#)]\npub fn f() {}\n',
    'pub fn f() { let feature = "hooks"; g(feature); }\n',
    // The condition ends at its own delimiter; indexing a `cfg` binding is not a macro.
    'pub fn f() { if cfg![test] { let feature = "hooks"; g(feature); } }\n',
    'pub fn f() { if cfg! { test } { let feature = "hooks"; g(feature); } }\n',
    'pub fn f() { cfg[{ let feature = "hooks"; g(feature) }]; }\n',
  ]) {
    assert.deepEqual(mk(lib, [ws]), [], lib);
  }
  // Every real cfg form does: the macro, and a cfg nested in a cfg_attr payload.
  for (const lib of [
    'pub fn f() -> bool { cfg!(feature = "hooks") }\n',
    'pub fn f() -> bool { cfg![feature = "hooks"] }\n',
    'pub fn f() -> bool { cfg! { feature = "hooks" } }\n',
    'pub fn f() -> bool { cfg ! [any(test, feature = "hooks")] }\n',
    'pub fn f() -> bool { cfg!(feature = r"hooks") || cfg!(feature = r#"hooks"#) }\n',
    '#[cfg_attr(all(), cfg(any(test, feature="hooks")))]\npub fn f() {}\n',
    'pub const S: &str = r#"x"#;\n#[cfg(any(test, feature = "hooks"))]\npub fn f() {}\n',
  ]) {
    assert.match(mk(lib, [ws]).join('\n'), /feature "hooks" gates code but is on in every/, lib);
  }
});

test('RED→GREEN: an exempt feature is rejected only when real cfg code gates on it', () => {
  const mk = (lib) => {
    const root = fixture({ cargo: '[features]\nfwd = []\n', lib, entries: [{}] });
    const matrix = { ...loadMatrix(root), exemptFeatures: { demo: { fwd: 'pure forward' } } };
    return coverageGaps({ root, matrix }).filter((g) => g.includes('is exempt'));
  };
  assert.deepEqual(mk('// feature = "fwd"\npub const S: &str = r#"#[cfg(feature = "fwd")]"#;\n'), []);
  assert.equal(mk('#[cfg(feature = "fwd")]\npub fn f() {}\n').length, 1);
  assert.equal(mk('#[cfg(feature="fwd")]\npub fn f() {}\n').length, 1);
});

test('RED: an inactive target-specific dependency cannot satisfy feature coverage', () => {
  for (const tgt of ["'cfg(windows)'", 'x86_64-pc-windows-msvc']) {
    const root = fixture({ cargo: '', lib: '', entries: [] });
    const put = (p, t) => {
      mkdirSync(dirname(join(root, p)), { recursive: true });
      writeFileSync(join(root, p), t);
    };
    put('demo/Cargo.toml', '[workspace]\nmembers = ["crates/*"]\n');
    put('demo/crates/a/Cargo.toml', `[package]\nname = "a"\n\n[target.${tgt}.dependencies]\nb = { path = "../b", features = ["x"] }\n\n${LINTS}`);
    put('demo/crates/a/src/lib.rs', '');
    put('demo/crates/b/Cargo.toml', `[package]\nname = "b"\n\n[features]\nx = []\n\n${LINTS}`);
    put('demo/crates/b/src/lib.rs', '#[cfg(feature = "x")]\nfn on() {}\n');
    const m = JSON.parse(readFileSync(join(root, 'scripts/clippy-matrix.json'), 'utf8'));
    const ws = { id: 'ws', job: 'j', dir: 'demo', workspace: true, target: 'host', scope: 'all-targets', features: [] };
    writeFileSync(join(root, 'scripts/clippy-matrix.json'), JSON.stringify({ ...m, entries: [ws] }));
    const out = gaps(root).join('\n');
    assert.match(out, /feature "x" is enabled by no clippy-matrix entry/, tgt);
    assert.match(out, /crates\/b\/src\/lib\.rs: #\[cfg\(feature = "x"\)\]/, tgt);
  }
});

test('unlintedCfg is an explicit, count-ratcheted allowlist (new sites and stale entries fail)', () => {
  const lib = '#[cfg(windows)]\nfn a() {}\n';
  const allow = (count) => ({ unlintedCfg: [{ file: 'demo/src/lib.rs', pred: 'windows', count, reason: 'r' }] });
  assert.deepEqual(gaps(fixture({ cargo: '', lib, entries: [{}], extra: allow(1) })), []);
  const two = `${lib}#[cfg(windows)]\nfn b() {}\n`;
  assert.match(gaps(fixture({ cargo: '', lib: two, entries: [{}], extra: allow(1) })).join('\n'), /occurs 2x/);
  assert.match(gaps(fixture({ cargo: '', lib: '', entries: [{}], extra: allow(1) })).join('\n'), /no longer exists/);
});

test('RED: a duplicate unlintedCfg record (same file + pred) fails instead of silently overriding', () => {
  const lib = '#[cfg(windows)]\nfn a() {}\n';
  const rec = { file: 'demo/src/lib.rs', pred: 'windows', count: 1, reason: 'r' };
  const extra = { unlintedCfg: [rec, { ...rec, reason: 'r2' }] };
  assert.match(gaps(fixture({ cargo: '', lib, entries: [{}], extra })).join('\n'), /duplicate unlintedCfg demo\/src\/lib\.rs/);
});

test('RED: a crate whose [lints.clippy] does not deny unwrap_used/expect_used', () => {
  const root = fixture({ cargo: '', lib: '', entries: [{}] });
  writeFileSync(join(root, 'demo/Cargo.toml'), '[package]\nname = "demo"\n');
  assert.match(gaps(root).join('\n'), /unwrap_used is not "deny"/);
});

test('RED: ci.yml drift — raw cargo clippy, unrequired job, job not invoking its entries', () => {
  const root = fixture({ cargo: '', lib: '', entries: [{}] });
  const wf = (body) => `jobs:\n  j:\n    name: J check\n    steps:\n${body}`;
  const required = new Set(['J check']);
  const run = (w, req = required) => coverageGaps({ root, workflow: w, requiredJobNames: req }).join('\n');
  assert.match(run(wf('      - run: cargo clippy -- -D warnings\n')), /runs `cargo clippy` directly/);
  assert.match(run(wf('      - run: echo\n')), /does not run `node scripts\/clippy-matrix.mjs run --job j`/);
  assert.match(
    run(wf('      # - run: node scripts/clippy-matrix.mjs run --job j\n      - run: echo\n')),
    /does not run `node scripts\/clippy-matrix.mjs run --job j`/,
  );
  assert.match(run(wf('      - run: node scripts/clippy-matrix.mjs run --job j\n'), new Set()), /not a required check/);
  assert.equal(run(wf('      - run: node scripts/clippy-matrix.mjs run --job j\n')), '');
});

test('RED→GREEN: a clippy job counts as required through a required aggregator that runs the fail-closed gate (#2422)', () => {
  const root = fixture({ cargo: '', lib: '', entries: [{}] });
  const clippy = '  j:\n    name: J clippy\n    steps:\n      - run: node scripts/clippy-matrix.mjs run --job j\n';
  const gate = (jobs, env = 'NEEDS: ${{ toJSON(needs) }}') =>
    `- name: gate\n        env:\n          ${env}\n        run: node scripts/ci-needs-gate.mjs ${jobs}`;
  const agg = (needs, step, cond = '${{ always() }}') =>
    `  gate:\n    name: Gate\n    needs: ${needs}\n${cond ? `    if: ${cond}\n` : ''}    steps:\n      ${step}\n`;
  const run = (w) => coverageGaps({ root, workflow: `jobs:\n${w}`, requiredJobNames: new Set(['Gate']) }).join('\n');
  const ok = (w) => assert.equal(run(w), '');
  const bad = (w) => assert.match(run(w), /not a required check/);
  bad(clippy);
  ok(clippy + agg('[changes, j]', gate('changes j')));
  ok(agg('j', gate('j')) + clippy);
  ok(clippy + agg('[changes, j, k]', gate('k j')));
  // Without always() the gate is skipped when clippy fails, and skipped counts as satisfied.
  bad(clippy + agg('[changes, j]', gate('j'), ''));
  bad(clippy + agg('[changes, j]', gate('j'), "github.ref == 'x'"));
  // Not in needs, or the gate does not name j.
  bad(clippy + agg('[changes, k]', gate('j')));
  bad(clippy + agg('[changes, j, k]', gate('k')));
  // Without the toJSON(needs) env, the gate sees nothing (and fails) — but the guard must not count it.
  bad(clippy + agg('[changes, j]', gate('j', 'NEEDS: "{}"')));
  bad(clippy + agg('[changes, j]', `- env:\n          NEEDS: \${{ toJSON(needs) }}\n        run: echo\n      - run: node scripts/ci-needs-gate.mjs j`));
  // Step- or job-level execution modifiers neutralise the gate (fail closed).
  const env = 'NEEDS: ${{ toJSON(needs) }}';
  for (const mod of ['continue-on-error: true', 'if: false', 'if: success()', "if: ${{ github.ref == 'x' }}"]) {
    bad(clippy + agg('[changes, j]', `- name: gate\n        ${mod}\n        env:\n          ${env}\n        run: node scripts/ci-needs-gate.mjs j`));
    bad(clippy + agg('[changes, j]', `- name: gate\n        env:\n          ${env}\n        run: node scripts/ci-needs-gate.mjs j\n        ${mod}`));
  }
  bad(clippy + agg('[changes, j]', gate('j')).replace('    steps:', '    continue-on-error: true\n    steps:'));
  // A modifier on a different step does not count against the gate step.
  ok(clippy + agg('[changes, j]', `- run: echo hi\n        if: false\n      ${gate('j')}`));
  // Hand-written shell comparisons and wrapped gate calls are never recognised (fail closed).
  for (const step of [
    '- run: echo ${{ needs.j.result }}',
    '- run: [ "${{ needs.j.result }}" = success ]',
    `- env:\n          NEEDS: \${{ toJSON(needs) }}\n        run: node scripts/ci-needs-gate.mjs j || true`,
    `- env:\n          NEEDS: \${{ toJSON(needs) }}\n        run: node scripts/ci-needs-gate.mjs j; true`,
    `- env:\n          NEEDS: \${{ toJSON(needs) }}\n        run: '! node scripts/ci-needs-gate.mjs j'`,
    `- env:\n          NEEDS: \${{ toJSON(needs) }}\n        run: node scripts/ci-needs-gate.mjs j # x`,
  ]) {
    bad(clippy + agg('[changes, j]', step));
  }
});

test('the real ci.yml server aggregator gates every split server job (#2422)', () => {
  const jobs = parseJobs(readFileSync(join(dirname(fileURLToPath(import.meta.url)), '..', '.github', 'workflows', 'ci.yml'), 'utf8'));
  for (const k of ['server-clippy', 'server-build', 'server-test']) {
    assert.ok(isRequiredJob(jobs, k, new Set(['server (clippy + test)'])), k);
  }
});

test('cfg predicate extraction + reachability', () => {
  const src = '#[cfg(feature = "a")]\n#[cfg_attr(not(feature = "b"), allow(dead_code))]\n/// #[cfg(doc_only)] in a comment\n';
  assert.deepEqual(cfgPredicates(src), ['feature = "a"', 'not(feature = "b")']);
  const conf = { features: new Set(['a']), cfg: { unix: true }, test: null };
  assert.equal(reachable('all(test, feature = "a")', conf), true);
  assert.equal(reachable('all(not(test), feature = "a")', { ...conf, test: false }), true);
  assert.equal(reachable('all(test, feature = "a")', { ...conf, test: false }), false);
  assert.equal(reachable('not(unix)', conf), false);
});

test('RED→GREEN: [[bin]] after [features] does not leak target keys into features', () => {
  const cargo = '[features]\nextra = []\n\n[[bin]]\nname = "tool"\npath = "src/bin/tool.rs"\n';
  const root = fixture({ cargo, lib: '', entries: [{ features: ['extra'] }] });
  mkdirSync(join(root, 'demo/src/bin'), { recursive: true });
  writeFileSync(join(root, 'demo/src/bin/tool.rs'), 'fn main() {}\n');
  assert.deepEqual(gaps(root), []);
});

test('RED→GREEN: a target is covered only by an entry enabling ALL its required-features', () => {
  const cargo = '[features]\na = []\nb = []\n\n[[bin]]\nname = "tool"\nrequired-features = ["a", "b"]\n';
  const mk = (entries) => {
    const root = fixture({ cargo, lib: '', entries });
    mkdirSync(join(root, 'demo/src/bin'), { recursive: true });
    writeFileSync(join(root, 'demo/src/bin/tool.rs'), '#[cfg(unix)]\nfn f() {}\nfn main() {}\n');
    return root;
  };
  assert.match(gaps(mk([{ features: ['a'] }, { features: ['b'] }])).join('\n'), /bin\/tool\.rs: #\[cfg\(unix\)\]/);
  assert.deepEqual(gaps(mk([{ features: ['a', 'b'] }])), []);
});

test('RED→GREEN: a target skipped by every entry is a gap even with no cfg sites', () => {
  const cargo = '[features]\na = []\nb = []\n\n[[bin]]\nname = "tool"\nrequired-features = ["a", "b"]\n';
  const mk = (entries) => {
    const root = fixture({ cargo, lib: '', entries });
    mkdirSync(join(root, 'demo/src/bin'), { recursive: true });
    writeFileSync(join(root, 'demo/src/bin/tool.rs'), 'fn main() { None::<u8>.unwrap(); }\n');
    return root;
  };
  assert.match(gaps(mk([{ features: ['a'] }, { features: ['b'] }])).join('\n'), /bin\/tool\.rs.*compiled by no clippy-matrix entry/);
  assert.deepEqual(gaps(mk([{ features: ['a', 'b'] }])), []);
});

test('RED→GREEN: a non-lib target with only --lib entries is a gap even with no cfg sites', () => {
  const root = fixture({ cargo: '', lib: '', entries: [{ scope: 'lib' }] });
  mkdirSync(join(root, 'demo/src/bin'), { recursive: true });
  writeFileSync(join(root, 'demo/src/bin/tool.rs'), 'fn main() {}\n');
  assert.match(gaps(root).join('\n'), /bin\/tool\.rs.*compiled by no clippy-matrix entry/);
});

test('mod children of tests/examples/benches roots resolve beside the root and inherit its gate', () => {
  for (const kind of ['tests', 'examples', 'benches']) {
    const g = fileGates([
      [`c/${kind}/tool.rs`, '#[cfg(feature = "rm")]\nmod child;\n'],
      [`c/${kind}/child/mod.rs`, 'pub fn f() {}\n'],
    ]);
    assert.equal(g.get(`c/${kind}/child/mod.rs`).routes[0].gate, 'feature = "rm"', `${kind}: child inherits the rm gate`);
  }
});

test('RED→GREEN: a module shared by several test targets is covered through ANY of them', () => {
  const shared = '#[cfg(not(unix))]\npub fn f() {}\n';
  const portable = 'mod shared;\n';
  const unixOnly = '#![cfg(unix)]\nmod shared;\n';
  const mk = (a, z, cargo = '') => {
    const root = fixture({ cargo, lib: '', entries: [{}, { target: 'x86_64-pc-windows-msvc' }] });
    mkdirSync(join(root, 'demo/tests/shared'), { recursive: true });
    writeFileSync(join(root, 'demo/tests/shared/mod.rs'), shared);
    writeFileSync(join(root, 'demo/tests/a.rs'), a);
    writeFileSync(join(root, 'demo/tests/z.rs'), z);
    return gaps(root).join('\n');
  };
  // Order-independent: one portable includer compiles the not(unix) arm.
  assert.equal(mk(portable, unixOnly), '');
  assert.equal(mk(unixOnly, portable), '');
  // No includer is compiled off unix: still a gap.
  assert.match(mk(unixOnly, unixOnly), /shared\/mod\.rs: #\[cfg\(not\(unix\)\)\]/);
  // Gate and target must hold on the SAME route: the portable includer is
  // skipped by every entry (required-features), so it cannot lend coverage.
  const cargo = '[features]\nx = []\n\n[[test]]\nname = "a"\npath = "tests/a.rs"\nrequired-features = ["x"]\n';
  const out = mk(portable, unixOnly, cargo);
  assert.match(out, /shared\/mod\.rs: #\[cfg\(not\(unix\)\)\]/);
  assert.match(out, /tests\/a\.rs: target is compiled by no/);
});

test('tests/examples/benches dirs nested under src/ are ordinary modules, not target roots', () => {
  for (const kind of ['tests', 'examples', 'benches']) {
    const g = fileGates([
      [`c/src/engine/${kind}/foo.rs`, '#[cfg(feature = "rm")]\nmod x;\n'],
      [`c/src/engine/${kind}/foo/x.rs`, 'pub fn f() {}\n'],
      [`c/src/engine/${kind}/x.rs`, 'pub fn f() {}\n'],
    ]);
    assert.ok(g.get(`c/src/engine/${kind}/foo/x.rs`).routes[0].gate, `${kind}: nested child inherits the rm gate`);
    assert.ok(!g.get(`c/src/engine/${kind}/x.rs`).routes[0].gate, `${kind}: sibling file is not mistaken for the child`);
  }
});

test('RED→GREEN: weak forwarding (b?/x) counts only once the optional dep is activated', () => {
  const cargo =
    '[workspace]\nmembers = ["../b"]\n\n[dependencies]\nb = { path = "../b", optional = true }\n\n[features]\nfwd = ["b?/x"]\non = ["dep:b"]\n';
  const mk = (features) => {
    const root = fixture({ cargo, lib: '', entries: [{ workspace: true, features }] });
    mkdirSync(join(root, 'b/src'), { recursive: true });
    writeFileSync(join(root, 'b/Cargo.toml'), `[package]\nname = "b"\n\n[features]\nx = []\n\n${LINTS}`);
    writeFileSync(join(root, 'b/src/lib.rs'), '#[cfg(feature = "x")]\npub fn f() {}\n');
    return gaps(root).join('\n');
  };
  // Inactive optional dep: `fwd` alone must NOT count b/x as linted.
  assert.match(mk(['fwd']), /feature = "x"/);
  // Activated (`dep:b`) in either order: the weak forward now applies.
  assert.doesNotMatch(mk(['fwd', 'on']), /feature = "x"/);
  assert.doesNotMatch(mk(['on', 'fwd']), /feature = "x"/);
});

test('RED→GREEN: features never forward through an inactive target-specific dependency', () => {
  const cargo =
    '[workspace]\nmembers = ["../b"]\n\n[target.\'cfg(windows)\'.dependencies]\nb = { path = "../b", optional = true }\n\n[features]\non = ["b/x"]\nweak = ["b?/x"]\n';
  for (const feat of ['on', 'weak']) {
    const root = fixture({ cargo, lib: '', entries: [{ workspace: true, features: [feat] }] });
    mkdirSync(join(root, 'b/src'), { recursive: true });
    writeFileSync(join(root, 'b/Cargo.toml'), `[package]\nname = "b"\n\n[features]\nx = []\n\n${LINTS}`);
    writeFileSync(join(root, 'b/src/lib.rs'), '#[cfg(feature = "x")]\npub fn f() {}\n');
    assert.match(gaps(root).join('\n'), /feature = "x"/, `${feat}: Linux build never compiles b/x`);
  }
});

test('RED→GREEN: unmodelled cfg atoms fail closed even when negated', () => {
  const conf = { features: new Set(), test: false, cfg: LIVE.hostCfg };
  for (const p of [
    'not(target_feature = "sse2")',
    'not(nano_custom)',
    'any(not(nano_other = "x"), windows)',
    'all(unix, not(target_has_atomic = "64"))',
  ]) {
    assert.equal(reachable(p, conf), false, p);
  }
  // A modelled branch still makes a mixed predicate reachable; `test` stays free.
  assert.equal(reachable('any(unix, not(nano_custom))', conf), true);
  assert.equal(reachable('all(test, not(windows))', { ...conf, test: null }), true);
  const lib = '#[cfg(not(target_feature = "sse2"))]\nfn f() {}\n';
  assert.match(gaps(fixture({ cargo: '', lib, entries: [{}] })).join('\n'), /target_feature = "sse2"/);
});
