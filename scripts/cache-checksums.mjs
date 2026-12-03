#!/usr/bin/env node
// Verify pinned SHA-256 checksums of executables/archives restored from the
// Actions cache (#2375). A cache entry is written by whichever run saves it
// first, so a compromised main-branch run could otherwise poison an entry that
// later jobs -- release jobs included -- restore and RUN. Each caching
// composite in .github/actions therefore verifies what it restored against a
// checksum pinned in this repository, ON RESTORE (not only on download), and
// fails closed on any mismatch. Guarded by scripts/cache-checksums.test.mjs.
//
// Pins live in .github/cache-checksums/<kind>/<id>.sha256, one per pinned tool
// version, so a version bump without a new pin fails the guard test locally.
//
// Usage:
//   node scripts/cache-checksums.mjs verify-file <file> <manifest>...
//       <file> must exist and its basename + SHA-256 must match a pin line.
//   node scripts/cache-checksums.mjs verify-dir <dir> <manifest>...
//       Every regular file under <dir> (a missing/empty dir passes: nothing
//       was restored) must match a pin line whose pattern matches its relative
//       path. Symlinks must stay inside <dir>; any other entry fails.
//   node scripts/cache-checksums.mjs verify-tree <dir> <manifest>
//       The whole tree's digest (see treeDigest) must equal the single pinned
//       `tree` line. A missing/empty dir fails, as does an
//       excluded marker that is missing, empty or a symlink. For large data trees (xwin).
//   node scripts/cache-checksums.mjs locked <Cargo.lock> <crate>  print its locked version
//   node scripts/cache-checksums.mjs record <dir>      print pin lines
//   node scripts/cache-checksums.mjs record-tree <dir> [exclude-pattern...]  print the tree pin line
//
// Manifest line format: `<sha256-hex>  <pattern>` -- `#` comments and blank
// lines are ignored. `exclude <pattern>` (verify-tree only) leaves a
// non-executable marker file with unstable content out of the tree digest. A pattern is a `/`-separated relative path in which `*`
// matches any run of characters within ONE path segment. Several lines may pin
// the same pattern (e.g. a gnu and a musl build both accepted upstream).
import { createHash } from 'node:crypto';
import { existsSync, lstatSync, readFileSync, readdirSync, readlinkSync, realpathSync, statSync } from 'node:fs';
import { basename, dirname, isAbsolute, join, normalize, relative, sep } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The locked version of a crate in a Cargo.lock text (exactly one entry). */
export function lockedVersion(lock, crate) {
  const re = new RegExp(`\\[\\[package\\]\\]\\s*\\nname = "${crate}"\\s*\\nversion = "([^"]+)"`, 'g');
  const found = [...lock.matchAll(re)].map((m) => m[1]);
  if (found.length !== 1) throw new Error(`expected exactly one locked ${crate}, found ${found.length}`);
  return found[0];
}

/** SHA-256 hex of a file's content. */
export function sha256File(path) {
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

/** Parse manifest text into `{ sha, pattern }` pins; malformed lines throw. */
export function parseManifest(text, name = 'manifest') {
  const pins = [];
  text.split('\n').forEach((raw, i) => {
    const line = raw.trim();
    if (line === '' || line.startsWith('#')) return;
    const ex = line.match(/^exclude\s+(\S.*)$/);
    if (ex) {
      pins.push({ exclude: ex[1] });
      return;
    }
    const m = line.match(/^([0-9a-f]{64})\s+(\S.*)$/);
    if (!m) throw new Error(`${name}:${i + 1}: malformed pin line: ${line}`);
    pins.push({ sha: m[1], pattern: m[2] });
  });
  return pins;
}

/** Load and merge pins from manifest files; a missing manifest fails closed. */
export function loadPins(manifests) {
  if (manifests.length === 0) throw new Error('no checksum manifest given');
  return manifests.flatMap((m) => {
    if (!existsSync(m)) {
      throw new Error(
        `no pinned checksums at ${m}: a pinned tool version was bumped without pinning its checksum. ` +
          'Fetch the artifact from its upstream release, then pin it with `node scripts/cache-checksums.mjs record <dir>` (#2375).',
      );
    }
    return parseManifest(readFileSync(m, 'utf8'), m);
  });
}

/** Does a `/`-separated relative path match a pattern (`*` = within one segment)? */
export function matches(pattern, rel) {
  const ps = pattern.split('/');
  const rs = rel.split('/');
  if (ps.length !== rs.length) return false;
  return ps.every((p, i) => {
    const re = new RegExp(`^${p.split('*').map((s) => s.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('[^/]*')}$`);
    return re.test(rs[i]);
  });
}

/**
 * Walk a tree: `{ files: [{rel, path}], links: [{rel, target}], other: [rel] }`,
 * each sorted by rel (POSIX separators).
 */
export function walk(root) {
  const files = [];
  const links = [];
  const other = [];
  const visit = (dir) => {
    for (const name of readdirSync(dir).sort()) {
      const path = join(dir, name);
      const rel = relative(root, path).split(sep).join('/');
      const st = lstatSync(path);
      if (st.isDirectory()) visit(path);
      else if (st.isFile()) files.push({ rel, path });
      else if (st.isSymbolicLink()) links.push({ rel, target: readlinkSync(path) });
      else other.push(rel);
    }
  };
  if (existsSync(root)) visit(root);
  const byRel = (a, b) => (a.rel < b.rel ? -1 : a.rel > b.rel ? 1 : 0);
  return { files: files.sort(byRel), links: links.sort(byRel), other: other.sort() };
}

/**
 * A symlink is allowed only if relative and its REAL resolution (following
 * every intermediate link, e.g. `alias -> .` then `x -> alias/../payload`)
 * stays inside the root and lands on a regular file or directory of the
 * walked tree -- so whatever a consumer opens through it was itself verified.
 * With `excludes` (verify-tree), the resolution must also not land on, under,
 * or (for a directory) above an excluded, never-hashed path.
 */
function linkProblem(root, { rel, target }, excludes = []) {
  if (isAbsolute(target)) return `${rel}: symlink to an absolute path (${target})`;
  const lexical = normalize(join(dirname(rel), target));
  if (lexical === '..' || lexical.startsWith(`..${sep}`) || lexical.startsWith('../')) {
    return `${rel}: symlink escapes the cache dir (${target})`;
  }
  let real;
  try {
    real = realpathSync(join(root, rel));
  } catch {
    return `${rel}: dangling or looping symlink (${target})`;
  }
  const back = relative(realpathSync(root), real);
  if (back === '..' || back.startsWith(`..${sep}`) || isAbsolute(back)) {
    return `${rel}: symlink resolves outside the cache dir (${target})`;
  }
  const st = statSync(real);
  if (!st.isFile() && !st.isDirectory()) return `${rel}: symlink to a special file (${target})`;
  if (excludes.length) {
    const realRel = back.split(sep).join('/');
    const parts = realRel === '' ? [] : realRel.split('/');
    const onOrUnder = parts.some((_, i) => excludes.some((e) => matches(e, parts.slice(0, i + 1).join('/'))));
    // A directory link exposes everything beneath it, so it must not contain an excluded path.
    const above =
      st.isDirectory() &&
      excludes.some((e) => {
        const es = e.split('/');
        return es.length > parts.length && (parts.length === 0 || matches(es.slice(0, parts.length).join('/'), realRel));
      });
    if (onOrUnder || above) return `${rel}: symlink resolves onto an excluded, unverified path (${target})`;
  }
  return null;
}

/** Problems with a single cached file; [] when it matches a pin. */
export function verifyFile(file, pins) {
  if (!existsSync(file)) return [`${file}: missing`];
  const st = lstatSync(file);
  if (!st.isFile()) return [`${file}: not a regular file`];
  const name = basename(file);
  const sha = sha256File(file);
  const candidates = pins.filter((p) => p.sha && matches(p.pattern, name));
  if (candidates.length === 0) return [`${file}: no pinned checksum for '${name}'`];
  if (!candidates.some((p) => p.sha === sha)) return [`${file}: sha256 ${sha} matches no pin for '${name}'`];
  return [];
}

/**
 * The entries a verified dir exposes, each with the content behind it: regular
 * files, plus file symlinks under their OWN name (a consumer opens a link by its
 * name, so its content must satisfy the pin for the link's path, review
 * r4782245849). Directory aliases would expose every beneath path under a
 * second name, so they are problems. Shared by verify-dir and record so the
 * pin generator can never drift from the verifier.
 */
function dirEntries(root) {
  const { files, links, other } = walk(root);
  const bad = other.map((rel) => `${rel}: not a regular file, directory or symlink`);
  const entries = [...files];
  for (const l of links) {
    const p = linkProblem(root, l);
    if (p) {
      bad.push(p);
      continue;
    }
    const real = realpathSync(join(root, l.rel));
    if (statSync(real).isDirectory()) bad.push(`${l.rel}: directory symlink not allowed in a verified dir (${l.target})`);
    else entries.push({ rel: l.rel, path: real });
  }
  entries.sort((a, b) => (a.rel < b.rel ? -1 : a.rel > b.rel ? 1 : 0));
  return { entries, bad };
}

/** Problems with a cached directory; [] when every entry is pinned. */
export function verifyDir(root, pins) {
  const { entries, bad } = dirEntries(root);
  for (const { rel, path } of entries) {
    const candidates = pins.filter((p) => p.sha && matches(p.pattern, rel));
    if (candidates.length === 0) {
      bad.push(`${rel}: unpinned file`);
      continue;
    }
    const sha = sha256File(path);
    if (!candidates.some((p) => p.sha === sha)) bad.push(`${rel}: sha256 ${sha} matches no pin`);
  }
  return bad;
}

/** Pin lines for a dir, exactly the set verify-dir checks. Throws on unpinnable entries. */
export function recordDir(root) {
  const { entries, bad } = dirEntries(root);
  if (bad.length) throw new Error(bad.join('\n'));
  return entries.map(({ rel, path }) => `${sha256File(path)}  ${rel}\n`).join('');
}

/**
 * Digest of a whole tree: SHA-256 over the sorted lines `f <sha256> <rel>` for
 * regular files and `l <target> <rel>` for symlinks. Independent of mtimes,
 * modes and the tree's location. Throws on entries that cannot be pinned.
 */
export function treeDigest(root, excludes = []) {
  const skip = ({ rel }) => !excludes.some((e) => matches(e, rel));
  const w = walk(root);
  const files = w.files.filter(skip);
  const links = w.links.filter(skip);
  const other = w.other;
  const bad = [...other.map((rel) => `${rel}: not a regular file, directory or symlink`)];
  // An excluded path is left out of the digest only as a REGULAR file: an
  // excluded symlink would let a writer of that marker (cargo-xwin's DONE)
  // follow it outside the tree unverified.
  for (const l of w.links.filter((l) => !skip(l))) bad.push(`${l.rel}: excluded path is a symlink (${l.target}); only regular files may be excluded`);
  for (const l of links) {
    const p = linkProblem(root, l, excludes);
    if (p) bad.push(p);
  }
  if (bad.length) throw new Error(bad.join('\n'));
  const lines = [
    ...files.map(({ rel, path }) => `f ${sha256File(path)} ${rel}`),
    ...links.map(({ rel, target }) => `l ${target} ${rel}`),
  ].sort();
  return { digest: createHash('sha256').update(lines.join('\n')).digest('hex'), count: lines.length };
}

/** Problems with a cached data tree; [] when its digest matches the `tree` pin. */
export function verifyTree(root, pins) {
  const tree = pins.filter((p) => p.pattern === 'tree');
  const excludes = pins.filter((p) => p.exclude).map((p) => p.exclude);
  if (tree.length !== 1) return ['manifest must pin exactly one `tree` line'];
  const w = walk(root);
  // Fail closed on an empty/missing tree: callers fetch on a cold cache BEFORE
  // verifying, so an empty tree here means the later consumer would download
  // unverified content after this, the only check.
  if (w.files.length === 0 && w.links.length === 0) return [`${root}: empty or missing tree`];
  // Every excluded marker must be present as a non-empty regular file: a
  // missing/empty marker makes the consumer (cargo-xwin's DONE) re-download.
  const missing = excludes
    .filter((e) => !w.files.some((f) => matches(e, f.rel) && statSync(f.path).size > 0))
    .map((e) => `${e}: excluded marker missing or empty`);
  let got;
  try {
    got = treeDigest(root, excludes).digest;
  } catch (e) {
    return [...missing, ...e.message.split('\n')];
  }
  if (missing.length) return missing;
  return got === tree[0].sha ? [] : [`${root}: tree digest ${got} != pinned ${tree[0].sha}`];
}

function main(argv) {
  const [cmd, target, ...manifests] = argv;
  let bad;
  switch (cmd) {
    case 'verify-file':
      bad = verifyFile(target, loadPins(manifests));
      break;
    case 'verify-dir':
      bad = verifyDir(target, loadPins(manifests));
      break;
    case 'verify-tree':
      bad = verifyTree(target, loadPins(manifests));
      break;
    case 'locked':
      process.stdout.write(`${lockedVersion(readFileSync(target, 'utf8'), manifests[0])}\n`);
      return 0;
    case 'record':
      process.stdout.write(recordDir(target));
      return 0;
    case 'record-tree':
      process.stdout.write(`${treeDigest(target, manifests).digest}  tree\n`);
      return 0;
    default:
      process.stderr.write('usage: cache-checksums.mjs verify-file|verify-dir|verify-tree|record|record-tree <path> [manifest...]\n');
      return 2;
  }
  if (bad.length) {
    for (const b of bad) process.stderr.write(`::error::cache checksum mismatch (#2375): ${b}\n`);
    process.stderr.write('Refusing to use an unverified cache entry (possible cache poisoning). Fail closed.\n');
    return 1;
  }
  process.stdout.write(`cache-checksums: ${cmd} ${target} OK\n`);
  return 0;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    process.exitCode = main(process.argv.slice(2));
  } catch (e) {
    process.stderr.write(`::error::${e.message}\n`);
    process.exitCode = 1;
  }
}
