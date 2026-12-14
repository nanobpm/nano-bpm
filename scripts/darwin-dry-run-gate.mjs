#!/usr/bin/env node
// Decides whether a pull_request run of publish-c8ctl-binaries.yml must run the
// darwin dry-run build (#2974). The darwin legs hold the org's macOS runners
// for 40-70 min, so a PR runs them only when its change can break a darwin
// build:
//
//   * the workflow file itself, rust-toolchain.toml or server/crates/nano-tls/**
//     changed, or
//   * server/Cargo.lock adds or changes a crate with native code: a `*-sys`
//     crate, the C build tools themselves (cc, cmake, bindgen), or a crate that
//     depends on one of them (e.g. aws-lc-sys, ring).
//
// Everything else (pure-Rust dependency bumps) only needs the Linux and Windows
// cross-build legs, which still run on every matching PR.
//
// CLI: node scripts/darwin-dry-run-gate.mjs <base-sha> <head-sha>
// Prints the reason and writes `darwin=true|false` to $GITHUB_OUTPUT if set.
import { execFileSync } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

export const DARWIN_PATHS = [
  '.github/workflows/publish-c8ctl-binaries.yml',
  '.github/c8ctl-build-matrix.json',
  'scripts/c8ctl-build-matrix.mjs',
  'rust-toolchain.toml',
];
export const DARWIN_PREFIXES = ['server/crates/nano-tls/'];
export const LOCKFILE = 'server/Cargo.lock';
export const NATIVE_BUILD_TOOLS = ['cc', 'cmake', 'bindgen'];

/**
 * Parses a Cargo.lock into [{ name, version, source, dependencies, depRefs }].
 * `dependencies` holds the bare crate names (for native classification);
 * `depRefs` keeps the full references (`cc 1.2.0`, with any source), so a
 * switch between two versions already in the lockfile still counts as a change.
 */
export function parseLockfile(text) {
  const packages = [];
  for (const chunk of (text ?? '').split(/^\[\[package\]\]\s*$/m).slice(1)) {
    const field = (k) => chunk.match(new RegExp(`^${k} = "([^"]*)"`, 'm'))?.[1] ?? '';
    const deps = chunk.match(/^dependencies = \[([\s\S]*?)\]/m)?.[1] ?? '';
    const depRefs = [...deps.matchAll(/"([^"]+)"/g)].map((m) => m[1]);
    const dependencies = depRefs.map((r) => r.split(' ')[0]);
    packages.push({ name: field('name'), version: field('version'), source: field('source'), dependencies, depRefs });
  }
  return packages;
}

export function isNative(pkg) {
  return (
    pkg.name.endsWith('-sys') ||
    NATIVE_BUILD_TOOLS.includes(pkg.name) ||
    pkg.dependencies.some((d) => NATIVE_BUILD_TOOLS.includes(d))
  );
}

const identity = (p) => [p.name, p.version, p.source, [...p.depRefs].sort().join(',')].join('|');

/** Packages added or changed (version, source or dependency list) in head. */
export function changedNativePackages(baseLock, headLock) {
  const base = new Set(parseLockfile(baseLock).map(identity));
  return parseLockfile(headLock).filter((p) => !base.has(identity(p)) && isNative(p));
}

/** @returns {{ darwin: boolean, reason: string }} */
export function decide(changedFiles, baseLock, headLock) {
  const hit = changedFiles.find(
    (f) => DARWIN_PATHS.includes(f) || DARWIN_PREFIXES.some((p) => f.startsWith(p)),
  );
  if (hit) return { darwin: true, reason: `${hit} changed` };
  if (changedFiles.includes(LOCKFILE)) {
    const native = changedNativePackages(baseLock, headLock);
    if (native.length > 0) {
      const list = native.map((p) => `${p.name} ${p.version}`).join(', ');
      return { darwin: true, reason: `${LOCKFILE} adds or changes native crates: ${list}` };
    }
    return { darwin: false, reason: `${LOCKFILE} changes no native crate` };
  }
  return { darwin: false, reason: 'no darwin-relevant change' };
}

function gitIn(cwd, ...args) {
  return execFileSync('git', args, { cwd, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 });
}

function show(sha, path, cwd) {
  try {
    return gitIn(cwd, 'show', `${sha}:${path}`);
  } catch {
    return '';
  }
}

/**
 * Decide for the PR `base...head`. Both the changed-file list and the base
 * lockfile come from the merge base, so changes main made after the PR
 * branched are never attributed to the PR.
 */
export function decideBetween(base, head, cwd) {
  const mergeBase = gitIn(cwd, 'merge-base', base, head).trim();
  const files = gitIn(cwd, 'diff', '--name-only', `${mergeBase}..${head}`).split('\n').filter(Boolean);
  return decide(files, show(mergeBase, LOCKFILE, cwd), show(head, LOCKFILE, cwd));
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const [base, head] = process.argv.slice(2);
  if (!base || !head) {
    console.error('usage: darwin-dry-run-gate.mjs <base-sha> <head-sha>');
    process.exit(2);
  }
  const { darwin, reason } = decideBetween(base, head);
  console.log(`darwin=${darwin}: ${reason}`);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `darwin=${darwin}\n`);
}
