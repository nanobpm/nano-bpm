#!/usr/bin/env node
// Derive the prebuilt libduckdb release the processos build links against
// (#1461). The single source of truth is the `libduckdb-sys` version locked in
// processos/Cargo.lock; duckdb-rs encodes the DuckDB release as
// 1.MAJOR_MINOR_PATCH.x (e.g. 1.10504.0 => DuckDB 1.5.4), mirroring
// `duckdb_version_from_pkg_version` in libduckdb-sys' build.rs.
//
// Usage: node scripts/libduckdb-version.mjs [--github-output]
//   prints `crate=`, `duckdb=`, `asset=` (release archive) and `format=` (zip|tar.gz) lines (to
//   $GITHUB_OUTPUT with --github-output).
//   Also prints `sha256=<digest>` of that release asset
//   (#2286). Bumping libduckdb-sys without adding its digest to
//   LIBDUCKDB_SHA256 fails here, so the download is never unverified.
import { appendFileSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

/**
 * sha256 of the release asset `libduckdbAsset(version)` names, per DuckDB
 * release (#2286).
 */
export const LIBDUCKDB_SHA256 = {
  '1.5.4': '838d98a85e697bab9935010c88a8c67d3312ccedcab4cb4a0ba01da65113bb70',
  '2.0.1': 'e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e',
};

/** The pinned archive digest for a DuckDB release; throws when unpinned. */
export function libduckdbSha256(version) {
  const sha = LIBDUCKDB_SHA256[version];
  if (!sha) throw new Error(`no pinned sha256 for libduckdb ${version}: add it to LIBDUCKDB_SHA256 in scripts/libduckdb-version.mjs`);
  return sha;
}

/** The locked `libduckdb-sys` crate version in a Cargo.lock text. */
export function lockedCrateVersion(lock) {
  const m = lock.match(/\[\[package\]\]\s*\nname = "libduckdb-sys"\s*\nversion = "([^"]+)"/);
  if (!m) throw new Error('processos/Cargo.lock has no libduckdb-sys package');
  return m[1];
}

/** duckdb-rs `1.MAJOR_MINOR_PATCH.x` crate version => DuckDB release version. */
export function duckdbVersion(crateVersion) {
  const encoded = Number.parseInt(crateVersion.split('.')[1] ?? '', 10);
  if (!Number.isInteger(encoded)) throw new Error(`unexpected libduckdb-sys version ${crateVersion}`);
  return `${Math.floor(encoded / 10000)}.${Math.floor(encoded / 100) % 100}.${encoded % 100}`;
}

/**
 * The linux-amd64 prebuilt-library release asset for a DuckDB version. DuckDB
 * 2.x stopped publishing `libduckdb-linux-amd64.zip` and ships
 * `duckdb-shared-libs-linux-amd64.tar.gz` instead (same libduckdb.so +
 * duckdb.h at the archive root), mirroring libduckdb-sys' build.rs.
 */
export function libduckdbAsset(duckdb) {
  const major = Number.parseInt(duckdb.split('.')[0] ?? '', 10);
  if (!Number.isInteger(major)) throw new Error(`unexpected DuckDB version ${duckdb}`);
  return major >= 2
    ? { asset: 'duckdb-shared-libs-linux-amd64.tar.gz', format: 'tar.gz' }
    : { asset: 'libduckdb-linux-amd64.zip', format: 'zip' };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const crate = lockedCrateVersion(readFileSync(join(root, 'processos', 'Cargo.lock'), 'utf8'));
  const duckdb = duckdbVersion(crate);
  const { asset, format } = libduckdbAsset(duckdb);
  const out = `crate=${crate}\nduckdb=${duckdb}\nasset=${asset}\nformat=${format}\nsha256=${libduckdbSha256(duckdb)}\n`;
  if (process.argv.includes('--github-output')) appendFileSync(process.env.GITHUB_OUTPUT, out);
  else process.stdout.write(out);
}
