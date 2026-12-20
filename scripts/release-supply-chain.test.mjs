// Guard (#2288): every release artifact is verifiable, and no publish path
// rests on a long-lived credential.
//
// Release binaries once shipped with no checksum, signature or attestation, the
// S3 mirror used a static IAM access key, the plugin-repo publish used a
// personal access token that overwrote a rolling release with `--clobber`, and
// npm provenance was force-disabled. A consumer could not detect a replaced
// binary, and a leaked key or PAT was a standing publish credential.
//
// The rules, for every workflow under .github/workflows and the release scripts:
//   1. Every JOB that publishes binaries (`gh release upload` or the helper)
//      itself writes a SHA256SUMS file (`sha256sum ... > SHA256SUMS`), attests
//      build provenance for exactly those files
//      (actions/attest-build-provenance `subject-checksums: ...SHA256SUMS`), and
//      has effective `id-token: write` + `attestations: write`. A sibling job's
//      safeguards do not count.
//   2. No static cloud key: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
//      never appear; S3 access goes through OIDC role assumption
//      (aws-actions/configure-aws-credentials with `role-to-assume`, no
//      static-key inputs) in the job that touches S3, with `id-token: write`.
//   3. No personal access token: no `secrets.*` (other than the per-run
//      GITHUB_TOKEN) is used as a GitHub token under any name; plugin-repo
//      writes take GH_TOKEN from a create-github-app-token output scoped to
//      c8ctl-plugin-nano.
//   4. No `--clobber` on a release upload: published assets are immutable.
//   5. npm provenance is never disabled (`NPM_CONFIG_PROVENANCE: 'false'`,
//      `${{ false }}`, `--provenance=false` or `--no-provenance`), and every
//      npm publish step has it effectively on (command flag, else the nearest
//      env: step, job, workflow). The repository is public.
//   6. A publishing job downloads build artifacts with download-artifact v8.0.2+
//      (fails on a digest mismatch) and checks a pattern download against the
//      run's build legs (scripts/verify-release-artifacts.sh) before signing;
//      only publishing jobs hold `contents: write`.
//   7. A publishing job runs only when every job it needs SUCCEEDED: no
//      job-level `continue-on-error:` on it or any job it (transitively) needs,
//      its `if:` keeps the success() gate, and `needs.<job>.result` is only ever
//      compared `== 'success'` (#2462).
//   8. (#2460) A release verifier's output is never piped (without pipefail the
//      pipe hides its failure); the S3 mirror reads only the directory the
//      published-release verifier checked (its arg 3), and every S3 object
//      outside a `latest/` prefix is written create-only (`put-object
//      --if-none-match '*'`). Rules 2-3 apply to every GitHub-token alias
//      (`RELEASE_GH_TOKEN`, `ATTEST_GH_TOKEN`, ...) and to the release scripts.
//   Every workflow is decoded with a real YAML parser (the pinned `yaml` package,
//   scripts/package.json) and the gates are judged on decoded values: a workflow
//   that does not parse, or a publishing job that uses an anchor, alias, merge key,
//   explicit tag or a key this guard does not know, fails closed (#2462).
//   Rule 1 is ordered: SHA256SUMS is written, then attested, before the first
//   publishing step of the job.
//
// Run: node --test scripts/release-supply-chain.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { execFileSync, spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { isPair, isScalar, parse, parseDocument, stringify, visit } from 'yaml';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const WORKFLOWS = join(root, '.github', 'workflows');

/** Workflows: raw text, and the canonical decoded text every rule reads (see parseWorkflow). */
function workflows() {
  return readdirSync(WORKFLOWS)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((file) => {
      const raw = readFileSync(join(WORKFLOWS, file), 'utf8');
      return { file, raw, text: parseWorkflow(raw).text };
    });
}

export function stripComments(text) {
  return joinContinuations(
    text
      .split('\n')
      .map((l) => l.replace(/(^|\s)#.*$/, ''))
      .join('\n'),
  );
}

/** Join backslash-continued shell lines so a flag on a continuation line is seen with its command. */
export function joinContinuations(text) {
  return text.replace(/\\[ \t]*\n[ \t]*/g, ' ');
}

const GH_CREATE_VALUE_FLAGS = new Set(['--repo', '-R', '--title', '-t', '--notes', '-n', '--notes-file', '-F',
  '--target', '--discussion-category', '--notes-start-tag']);

/** Does a `gh release create` command attach files (positional args beyond the tag)? */
export function releaseCreateAttachesAssets(text) {
  for (const m of text.matchAll(/\bgh release create\b([^\n;|&]*)/g)) {
    const toks = m[1].match(/"[^"]*"|'[^']*'|\S+/g) ?? [];
    let positional = 0;
    for (let i = 0; i < toks.length; i++) {
      if (toks[i].startsWith('-')) { if (GH_CREATE_VALUE_FLAGS.has(toks[i])) i++; continue; }
      positional++;
    }
    if (positional > 1) return true;
  }
  return false;
}

/** `gh release upload ... --clobber` anywhere in one (continuation-joined) command. */
export const CLOBBER = /\bgh release upload\b[^\n;|&]*--clobber\b/;

const RELEASE_SCRIPTS = readdirSync(join(root, 'scripts'))
  .filter((f) => /release[\w-]*\.(mjs|js|sh)$/.test(f) && !/\.test\./.test(f))
  .map((file) => ({ file: `scripts/${file}`, text: stripComments(readFileSync(join(root, 'scripts', file), 'utf8')) }));

/** Does the workflow attach binaries to a GitHub release (directly or via the helper)? */
/** One S3 write matcher shared by every detection path, so no write command is seen by one check and missed by another. */
export const S3_WRITE = /\baws s3 (?:cp|sync|mv)\b|\baws s3api put-object\b/;

export function publishesBinaryAssets(text) {
  return /\bgh release upload\b|scripts\/publish-release-assets\.sh\b/.test(text) || S3_WRITE.test(text) || releaseCreateAttachesAssets(text);
}

/**
 * Parse a workflow with a real YAML parser and re-emit it in one canonical layout (#2462).
 * Every check below reads DECODED values: quoted or escaped keys, block scalars with blank
 * lines, flow collections and comments all decode before any rule looks at them, so no
 * spelling of a key or condition can slip past a text matcher. Returns `doc` (the parsed
 * object), `text` (canonical: 2-space indent, plain keys, no comments, no line folding),
 * `errors` (parse errors: fail closed) and `hazards` (anchors, aliases, merge keys and explicit
 * tags, each with the job it sits in, or null outside `jobs:`). A hazard in a publishing job,
 * or outside `jobs:` in a workflow that publishes, is a violation: it could hide a gate.
 */
export function parseWorkflow(raw) {
  const d = parseDocument(raw, { merge: false, uniqueKeys: true, prettyErrors: false });
  const errors = d.errors.map((e) => `does not parse as YAML: ${e.message.split('\n')[0]}`);
  if (errors.length) return { doc: null, text: '', errors, hazards: [] };
  // Where each anchor, alias, merge key or tag sits: the job it is under (null: outside `jobs:`).
  const hazards = [];
  const where = (path) => {
    const pairs = path.filter((n) => isPair(n));
    if (!pairs.length || !isScalar(pairs[0].key) || pairs[0].key.value !== 'jobs') return null;
    return pairs[1] && isScalar(pairs[1].key) ? String(pairs[1].key.value) : null;
  };
  visit(d, {
    Alias(_, n, path) { hazards.push({ job: where(path), why: `uses a YAML alias (*${n.source}); spell every key and condition out` }); },
    Node(_, n, path) {
      if (n.anchor) hazards.push({ job: where(path), why: `uses a YAML anchor (&${n.anchor}); spell every key and condition out` });
      if (n.tag) hazards.push({ job: where(path), why: `uses an explicit YAML tag (${n.tag})` });
    },
    Pair(_, p, path) {
      if (isScalar(p.key) && p.key.value === '<<') hazards.push({ job: where([...path, p]), why: 'uses a YAML merge key (<<)' });
    },
  });
  const doc = d.toJS({ maxAliasCount: 1000 }) ?? {};
  // Shell comments never execute and a continuation never crosses a step: strip comments and
  // join continuations inside each step's decoded `run:` only, so a commented-out safeguard is
  // not counted and a trailing `\` cannot swallow the next step's line.
  for (const job of isMap(doc) && isMap(doc.jobs) ? Object.values(doc.jobs) : [])
    for (const st of isMap(job) && Array.isArray(job.steps) ? job.steps : [])
      if (isMap(st) && typeof st.run === 'string') st.run = stripComments(st.run);
  const text = (stringify(doc, { lineWidth: 0, minContentWidth: 0, indent: 2, indentSeq: true }));
  return { doc: isMap(doc) ? doc : {}, text, errors, hazards };
}

/** Workflow job keys this guard understands; anything else on a publishing job fails closed. */
const JOB_KEYS = new Set(['name', 'needs', 'runs-on', 'permissions', 'environment', 'concurrency', 'outputs', 'env',
  'defaults', 'if', 'steps', 'timeout-minutes', 'strategy', 'container', 'services', 'continue-on-error']);
/** Step keys this guard understands; anything else on a publishing job's step fails closed. */
const STEP_KEYS = new Set(['id', 'if', 'name', 'uses', 'run', 'shell', 'with', 'env', 'continue-on-error',
  'timeout-minutes', 'working-directory']);

const isMap = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
/** A step that is conditional or tolerates failure (decoded keys). */
const gatedStep = (o) => isMap(o) && (Object.hasOwn(o, 'if') || Object.hasOwn(o, 'continue-on-error'));

/**
 * Split a canonical workflow into its top-level preamble and its jobs (2-space keys
 * under `jobs:`), so every rule is checked against the job that publishes,
 * never satisfied by a sibling job. Each job carries its decoded object as `obj`.
 */
export function splitJobs(text, doc = parse(text) ?? {}) {
  const lines = text.split('\n');
  const at = lines.findIndex((l) => /^jobs:\s*$/.test(l));
  if (at < 0) return { preamble: text, jobs: [] };
  const jobs = [];
  for (const l of lines.slice(at + 1)) {
    const m = /^ {2}([A-Za-z0-9_-]+):\s*$/.exec(l);
    if (m) jobs.push({ name: m[1], text: '', obj: isMap(doc.jobs) ? doc.jobs[m[1]] : undefined });
    else if (/^\S/.test(l)) break;
    else if (jobs.length) jobs[jobs.length - 1].text += `${l}\n`;
  }
  return { preamble: lines.slice(0, at).join('\n'), jobs };
}

/** The permissions block that applies to a job (its own, else the workflow's). */
function effectivePermissions(preamble, job) {
  const block = (t, indent) => {
    const m = new RegExp(`^${indent}permissions:[^\\n]*\\n((?:${indent} +[^\\n]*\\n?)*)`, 'm').exec(t);
    return m ? m[0] : null;
  };
  return block(job, ' {4}') ?? block(`${preamble}\n`, '') ?? '';
}

const grants = (perms, scope) => new RegExp(`\\b${scope}:\\s*write\\b|permissions:\\s*write-all\\b`).test(perms);

const SUMS_WRITER = /\bsha256sum\b(?![^\n]*--check)[^\n]*>\s*SHA256SUMS\b/;
const PUBLISH_STEP = { test: (t) => publishesBinaryAssets(t) };
/** Steps that point consumers at a release: the plugin marker bump or an S3 mirror. */
const POINTER = new RegExp(`${S3_WRITE.source}|nanobpmn-binary\\.json`);

/** The release verifiers: their exit status is the gate, so nothing may swallow it. */
const VERIFIER = /\bscripts\/verify-(?:release-dir|published-release|release-artifacts)\.sh\b/;

/**
 * Why a step's shell pipes a verifier into another command (#2460). Without `pipefail` the
 * pipeline's status is the logger's, so a failed verification passes; rather than trust every
 * shell to set it, a verifier's output is never piped.
 */
export function verifierPipeViolations(run) {
  // Conservative across lines: a pipe anywhere after the first verifier may close a `{ ... }` or
  // `( ... )` group that contains it (#3543 review), so any later pipe in the step is flagged.
  const text = joinContinuations(run);
  const at = text.search(VERIFIER);
  return at >= 0 && /(?:^|[^|])\|(?!\|)/.test(text.slice(at))
    ? ['a release verifier must not be piped (a pipe without pipefail hides its failure); redirect to a file instead']
    : [];
}

/**
 * Why a text carries a long-lived credential (shared by workflows and release scripts, #2460):
 * a static AWS access key, or a non-per-run secret used as a GitHub token under any alias
 * (`GH_TOKEN`, `GITHUB_TOKEN`, `RELEASE_GH_TOKEN`, `ATTEST_GH_TOKEN`, `token:`, ...).
 */
export function staticCredentialViolations(text) {
  const why = [];
  if (/\bAWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY)\b/.test(text))
    why.push('uses a static AWS access key instead of OIDC role assumption');
  for (const m of text.matchAll(/\b(?:\w*GH_TOKEN|\w*GITHUB_TOKEN|token):\s*\$\{\{\s*secrets\.(\w+)/g))
    if (m[1] !== 'GITHUB_TOKEN') why.push(`uses the long-lived secret ${m[1]} as a GitHub token`);
  return why;
}

const unquote = (t) => t.replace(/["']/g, '');

/**
 * The shell words of a command line, quotes removed (#3543 review). Adjacent quoted and unquoted
 * fragments form ONE word (`"$D"/../x` is `$D/../x`), so a path check never sees a truncated
 * prefix. The single tokenizer for every parser in this guard.
 */
export function shellWords(line) {
  return (line.match(/(?:"[^"]*"|'[^']*'|[^\s"'])+/g) ?? []).map(unquote);
}

/** The S3 writes in a shell text: `{ src, key, createOnly }` (downloads from s3:// are skipped). */
export function s3Writes(run) {
  const out = [];
  // A command substitution (`r="$(aws ...)"`, `` `aws ...` ``) still runs the write: its body is
  // a command of its own, so substitution boundaries (and pipes) split commands too (#3543 review).
  const flat = joinContinuations(run).replace(/"?\$\(|\)"?|`/g, '\n');
  // Every command boundary, including a single background `&` (not `>&`/`&>` redirects): each
  // command a list runs is checked, not only the first (#3543 review).
  for (const cmd of flat.split(/\n|;|&&|\|\||\||(?<![<>&])&(?![>&])|\bdo\b|\bthen\b|\belse\b/)) {
    const toks = shellWords(cmd);
    const i = toks.findIndex((t, k) => t === 'aws' && (toks[k + 1] === 's3' || toks[k + 1] === 's3api'));
    if (i < 0) {
      // Fail closed: a write the detector sees but this parser cannot is never silently skipped.
      if (S3_WRITE.test(cmd)) out.push({ src: '', key: '', createOnly: false, unparsed: cmd.trim() });
      continue;
    }
    if (toks[i + 1] === 's3' && /^(?:cp|sync|mv)$/.test(toks[i + 2] ?? '')) {
      const pos = toks.slice(i + 3).filter((t, k, a) => !t.startsWith('-') && !(k > 0 && /^--(?:content-type|cache-control|exclude|include|region|storage-class)$/.test(a[k - 1])));
      const [src = '', dst = ''] = pos;
      if (src.startsWith('s3://') && !dst.startsWith('s3://')) continue;
      out.push({ src, key: dst.replace(/^s3:\/\/[^/]*\/?/, ''), createOnly: false });
    } else if (toks[i + 1] === 's3api' && toks[i + 2] === 'put-object') {
      const arg = (f) => { const k = toks.indexOf(f, i); return k >= 0 ? toks[k + 1] ?? '' : ''; };
      out.push({ src: arg('--body'), key: arg('--key'), createOnly: toks.includes('--if-none-match', i) });
    }
  }
  return out;
}

/**
 * Why a step's S3 writes break the mirror rules (#2460): every source is the verifier's output
 * dir `dir` (a path under it, a `for` variable looping over it, or a file the step itself
 * writes), and every object outside a `latest/` prefix is written create-only
 * (`put-object --if-none-match '*'`), so a versioned object is never replaced.
 */
export function s3MirrorViolations(run, dir) {
  const why = [];
  const text = unquote(joinContinuations(run));
  const d = dir ? unquote(dir).replace(/\/+$/, '') : null;
  for (const { src, key, createOnly, unparsed } of s3Writes(run)) {
    if (unparsed !== undefined) {
      why.push(`cannot parse the S3 write ${JSON.stringify(unparsed)}: write it as a plain \`aws s3 ...\` / \`aws s3api put-object ...\` command`);
      continue;
    }
    const esc = (x) => x.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const generated = (f) => /^[\w.-]+$/.test(f) && new RegExp(`>\\s*${esc(f)}(?:\\s|$)`).test(text);
    // No `..` component: `<dir>/../x` is lexically under the dir but resolves outside it.
    const under = (f) => d !== null && !f.split('/').includes('..') && (f === d || f.startsWith(`${d}/`));
    // A loop variable is bound only when EVERY word it iterates is.
    const v = /^\$\{?(\w+)\}?$/.exec(src)?.[1];
    // Every loop binding the variable must be bound: two loops may reuse one name (#3543 review).
    const loops = v ? [...text.matchAll(new RegExp(`\\bfor\\s+${v}\\s+in\\s+([^;\\n]*)`, 'g'))].map((m) => m[1].trim().split(/\s+/)) : [];
    const bound = under(src) || generated(src) || (loops.length > 0 && loops.every((l) => l.length > 0 && l.every((w) => under(w) || generated(w))));
    if (!bound) why.push(`mirrors ${JSON.stringify(src)}: an S3 source must be the verified output dir of scripts/verify-published-release.sh (arg 3)`);
    if (!/(?:^|\/)latest(?:\/|$)/.test(key) && !createOnly)
      why.push(`writes ${JSON.stringify(key)} without a create-only condition: only latest/ may be overwritten (use \`aws s3api put-object --if-none-match '*'\`)`);
  }
  return why;
}

/**
 * Whether a DECODED `if:` value keeps the default success() gate: an allow-list, so the only
 * status function permitted is a plain, un-negated `success()`, and when it is present it
 * must be mandatory: the whole condition is `success()` or `success() && <rest>`, where
 * `<rest>` has no `||` and no further status call (so `success() || x` and
 * `success() == false` cannot reopen publishing after a failed signing step). An absent
 * condition (undefined) keeps the gate; a non-scalar one fails closed.
 */
export function keepsSuccessGate(cond) {
  if (cond === undefined || cond === null) return true;
  if (typeof cond === 'boolean' || typeof cond === 'number') return true;
  if (typeof cond !== 'string') return false;
  const expr = cond.replace(/\$\{\{|\}\}/g, ' ').trim();
  const calls = [...expr.matchAll(/(!?)\s*\b(success|failure|always|cancelled)\s*\(/gi)];
  if (!calls.every(([, neg, fn]) => fn.toLowerCase() === 'success' && !neg)) return false;
  if (calls.length === 0) return true;
  const m = /^success\(\)\s*(?:&&([\s\S]*))?$/i.exec(expr);
  if (!m) return false;
  const rest = m[1] ?? '';
  return !rest.includes('||') && !/\b(success|failure|always|cancelled)\s*\(/i.test(rest);
}

/** A job's steps in order: canonical texts (`text`) paired with decoded objects (`obj`). */
function jobSteps(job) {
  const lines = job.text.split('\n');
  const at = lines.findIndex((l) => /^ {4}steps:\s*$/.test(l));
  const out = [];
  for (const l of at < 0 ? [] : lines.slice(at + 1)) {
    if (/^ {4}\S/.test(l)) break;
    if (/^ {6}- /.test(l)) out.push(`${l}\n`);
    else if (out.length) out[out.length - 1] += `${l}\n`;
  }
  const objs = isMap(job.obj) && Array.isArray(job.obj.steps) ? job.obj.steps : [];
  return out.map((text, i) => ({ text, obj: objs[i] }));
}

const DOWNLOAD = /^actions\/download-artifact@(\S+)$/;
/** download-artifact refs that FAIL on a digest mismatch (v8+; v7 only warns). Pin comments are stripped, so pins are listed by SHA. */
const DOWNLOAD_FAILS_ON_MISMATCH = /^(?:9000827ccba6bdab643e8b6fd33ac0654aef8333|v(?:[89]|[1-9]\d+)(?:\.\d+)*)$/;
const VERIFY_SET = /\bscripts\/verify-release-artifacts\.sh\b/;
/** The download-artifact ref a step uses, or undefined. */
const downloadRef = (o) => (isMap(o) && typeof o.uses === 'string' ? DOWNLOAD.exec(o.uses.trim())?.[1] : undefined);

/**
 * Why one download-artifact step is unsafe (shared by publishing and build jobs): its ref must
 * fail on a digest mismatch (v8.0.2+), `digest-mismatch` unset or `error`, and the step must
 * neither be conditional nor tolerate failure, or a mismatch no longer stops the job.
 */
export function downloadStepViolations(o, ref) {
  const why = [];
  if (!DOWNLOAD_FAILS_ON_MISMATCH.test(ref)) why.push('downloads artifacts with an actions/download-artifact ref that does not fail on a digest mismatch (pin v8.0.2+)');
  const dm = stepWithValue(o, 'digest-mismatch');
  if (dm !== undefined && dm.toLowerCase() !== 'error') why.push('download-artifact must keep `digest-mismatch: error`');
  if (gatedStep(o))
    why.push('the artifact download must not be conditional (`if:`) or tolerate failure (`continue-on-error:`)');
  return why;
}

/**
 * Why a publishing job's artifact downloads are unsafe: download-artifact must be a ref that
 * fails on a digest mismatch (v8.0.2+), `digest-mismatch` unset or `error`, and a `pattern:`
 * download must be followed by verify-release-artifacts.sh before SHA256SUMS is written.
 */
export function downloadArtifactViolations(steps, sumAt) {
  const why = [];
  steps.forEach(({ obj }, i) => {
    const ref = downloadRef(obj);
    if (ref === undefined) return;
    why.push(...downloadStepViolations(obj, ref));
    if (stepWithValue(obj, 'pattern') !== undefined) {
      const v = steps.findIndex((u, j) => j > i && VERIFY_SET.test(u.text));
      if (v < 0 || (sumAt >= 0 && v > sumAt))
        why.push('a pattern download must be verified complete (verify-release-artifacts.sh) before SHA256SUMS is written');
      else if (gatedStep(steps[v].obj))
        why.push('the artifact-set check must not be conditional (`if:`) or tolerate failure (`continue-on-error:`)');
    }
  });
  return why;
}

/** A decoded `with:` input's value on a step (as a string), or undefined when unset. */
function stepWithValue(o, key) {
  const w = isMap(o) && isMap(o.with) ? o.with : {};
  return Object.hasOwn(w, key) ? String(w[key]) : undefined;
}

/**
 * The job names in a DECODED `needs:` value (a string or a list of strings). Returns null for
 * any other shape (an expression, a map, a non-string item), so the caller fails closed
 * instead of silently skipping a dependency.
 */
export function jobNeeds(needs) {
  if (needs === undefined) return [];
  const items = typeof needs === 'string' ? [needs] : Array.isArray(needs) ? needs : null;
  if (!items || !items.every((n) => typeof n === 'string' && /^[\w-]+$/.test(n))) return null;
  return items;
}

/**
 * Why a publishing job's job-level gate lets it run past a failed, skipped or tolerated
 * dependency (#2462), judged on the decoded jobs map: neither it nor any (transitive) needed
 * job may set `continue-on-error:`, its keys and its steps' keys must all be known, its `if:`
 * must keep the implicit success() gate, and any `needs.<job>.result` it reads must be
 * compared `== 'success'`.
 */
export function jobGateViolations(jobsObj, name) {
  const why = [];
  const jobs = isMap(jobsObj) ? jobsObj : {};
  const seen = new Set();
  const walk = (n) => {
    if (seen.has(n)) return;
    seen.add(n);
    const j = Object.hasOwn(jobs, n) ? jobs[n] : undefined;
    if (!isMap(j)) { why.push(`needs unknown job ${n}`); return; }
    if (Object.hasOwn(j, 'continue-on-error'))
      why.push(n === name ? 'a publishing job must not set `continue-on-error:`'
        : `needed job ${n} must not set \`continue-on-error:\` (its failure must stop the publish)`);
    const deps = jobNeeds(j.needs);
    if (deps === null) { why.push(`job ${n} has a \`needs:\` value this guard cannot parse`); return; }
    for (const d of deps) walk(d);
  };
  walk(name);
  const job = isMap(jobs[name]) ? jobs[name] : {};
  for (const k of Object.keys(job)) if (!JOB_KEYS.has(k)) why.push(`a publishing job has a key this guard does not know: ${JSON.stringify(k)}`);
  if (Object.hasOwn(job, 'steps') && !Array.isArray(job.steps)) why.push('a publishing job\'s `steps:` must be a list');
  for (const s of Array.isArray(job.steps) ? job.steps : []) {
    if (!isMap(s)) { why.push('a publishing job has a step that is not a mapping'); continue; }
    for (const k of Object.keys(s)) if (!STEP_KEYS.has(k)) why.push(`a publishing job has a step key this guard does not know: ${JSON.stringify(k)}`);
  }
  const cond = job.if;
  if (!keepsSuccessGate(cond)) why.push('a publishing job may only use `success()` as its status check');
  const c = typeof cond === 'string' ? cond : '';
  for (const m of c.matchAll(/needs\.([\w-]+)\.result\s*(==|!=)\s*'?(\w+)'?/g))
    if (m[2] !== '==' || m[3] !== 'success') why.push(`requires needs.${m[1]}.result == 'success'`);
  if (/needs\.[\w-]+\.result/.test(c.replace(/needs\.[\w-]+\.result\s*(?:==|!=)\s*'?\w+'?/g, '')))
    why.push('compare every needs.<job>.result to \'success\'');
  return why;
}

/** Why a workflow breaks rules 1-4 (empty when it is clean). */
export function binaryViolations(raw) {
  const why = [];
  // Every rule reads the decoded workflow; one that cannot be decoded safely fails closed (#2462).
  const parsed = parseWorkflow(raw);
  if (parsed.errors.length) return parsed.errors;
  const { doc, text } = parsed;
  const { preamble, jobs } = splitJobs(text, doc);
  // Every decoded job must be one this guard split out, or a job could escape every rule.
  for (const k of isMap(doc.jobs) ? Object.keys(doc.jobs) : [])
    if (!jobs.some((j) => j.name === k)) why.push(`job ${JSON.stringify(k)} has a name this guard cannot check (use [A-Za-z0-9_-])`);
  const publishing = new Set(jobs.filter((j) => publishesBinaryAssets(j.text)).map((j) => j.name));
  for (const h of parsed.hazards)
    if (h.job === null ? publishesBinaryAssets(text) : publishing.has(h.job)) why.push(h.job === null ? h.why : `${h.job}: ${h.why}`);
  for (const jobRec of jobs.length ? jobs : [{ name: '(top level)', text, obj: doc }]) {
    const { name, text: job } = jobRec;
    const perms = effectivePermissions(preamble, job);
    if (publishesBinaryAssets(job)) {
      // A writer, not a `sha256sum --check` of an existing manifest.
      if (!SUMS_WRITER.test(job))
        why.push(`${name}: publishes binaries without writing a SHA256SUMS file`);
      const attest = /uses:\s*actions\/attest-build-provenance@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      if (!attest) why.push(`${name}: publishes binaries without actions/attest-build-provenance`);
      else if (!/subject-checksums:\s*\S*SHA256SUMS\b/.test(attest[1]))
        why.push(`${name}: attestation does not cover the files listed in SHA256SUMS (subject-checksums)`);
      // Ordered: manifest written, then attested, then the first publish.
      const steps = jobSteps(jobRec);
      const first = (re) => steps.findIndex((t) => re.test(t.text));
      const sumAt = first(SUMS_WRITER), attAt = first(/uses:\s*actions\/attest-build-provenance@/), pubAt = first(PUBLISH_STEP);
      if (sumAt >= 0 && attAt >= 0 && pubAt >= 0 && !(sumAt < attAt && attAt < pubAt))
        why.push(`${name}: SHA256SUMS must be written, then attested, before any asset is published`);
      // The manifest writer always runs and its failure stops the job, or a stale manifest could be attested.
      if (sumAt >= 0 && gatedStep(steps[sumAt].obj))
        why.push(`${name}: the SHA256SUMS writer must not be conditional (\`if:\`) or tolerate failure (\`continue-on-error:\`)`);
      // The signing step always runs and its failure stops the job.
      if (attAt >= 0 && gatedStep(steps[attAt].obj))
        why.push(`${name}: the attestation step must not be conditional (\`if:\`) or tolerate failure (\`continue-on-error:\`)`);
      // A publish must not override the default success() gate, or a failed signing step need not stop it.
      for (const t of steps.filter((s) => PUBLISH_STEP.test(s.text)))
        if (!keepsSuccessGate(t.obj?.if))
          why.push(`${name}: a publishing step may only use \`success()\` as its status check`);
      // Downloaded build artifacts: digest-checked (download-artifact v8+, mismatch = error) and,
      // for a pattern download, verified complete against the build matrix before signing.
      for (const d of downloadArtifactViolations(steps, sumAt)) why.push(`${name}: ${d}`);
      // Fail closed on every user-downloadable copy: the local set is checksum- AND
      // provenance-verified before it is published, and the PUBLISHED release (never a
      // draft) is re-verified as downloaded before any pointer (plugin marker, S3 mirror)
      // selects it; the mirror redistributes only that verified copy.
      const GH_WRITE = /\bgh release (?:upload|create|edit)\b|scripts\/publish-release-assets\.sh\b/;
      const ghPubAt = steps.findLastIndex((t) => GH_WRITE.test(t.text));
      const preAt = first(/\bscripts\/verify-release-dir\.sh\b/);
      const postAt = first(/\bscripts\/verify-published-release\.sh\b/);
      const ptrAt = first(POINTER);
      if (preAt < 0 || !(attAt >= 0 && attAt < preAt && (pubAt < 0 || preAt < pubAt)))
        why.push(`${name}: run scripts/verify-release-dir.sh after attestation and before any asset is published`);
      if (ghPubAt >= 0 && ptrAt >= 0 && !(postAt > ghPubAt && postAt < ptrAt))
        why.push(`${name}: run scripts/verify-published-release.sh after the release is published and before any pointer or mirror selects it`);
      if (postAt >= 0 && !/verify-published-release\.sh\s+(?:\S+\s+){4}\S*\bSHA256SUMS\b/.test(steps[postAt].text))
        why.push(`${name}: pass the locally verified SHA256SUMS to scripts/verify-published-release.sh so a valid subset cannot pass`);
      // A pointer (marker bump, S3 mirror) must not run after a failed verification either.
      for (const t of steps.filter((s) => POINTER.test(s.text)))
        if (!keepsSuccessGate(t.obj?.if))
          why.push(`${name}: a pointer step (plugin marker, S3 mirror) may only use \`success()\` as its status check`);
      for (const t of steps)
        for (const v of verifierPipeViolations(typeof t.obj?.run === 'string' ? t.obj.run : '')) why.push(`${name}: ${v}`);
      for (const at of [preAt, postAt])
        if (at >= 0 && gatedStep(steps[at].obj))
          why.push(`${name}: release verification steps must not be conditional (\`if:\`) or tolerate failure (\`continue-on-error:\`)`);
      for (const t of steps.filter((x) => S3_WRITE.test(x.text)))
        if (/\bdist\b/.test(t.text)) why.push(`${name}: mirror only the verified published copy, never the local \`dist\``);
      // The mirror reads exactly the directory the published-release verifier checked (#2460).
      const verifiedDir = postAt >= 0
        ? (() => {
          const line = joinContinuations(steps[postAt].text).split('\n').find((l) => /verify-published-release\.sh/.test(l)) ?? '';
          const w = shellWords(line);
          const k = w.findIndex((x) => /verify-published-release\.sh$/.test(x));
          return k >= 0 ? (w[k + 3] ?? null) : null;
        })()
        : null;
      for (const t of steps) {
        const run = typeof t.obj?.run === 'string' ? t.obj.run : '';
        for (const v of s3MirrorViolations(run, verifiedDir)) why.push(`${name}: ${v}`);
      }
      if (!grants(perms, 'id-token') || !grants(perms, 'attestations'))
        why.push(`${name}: attestation needs \`id-token: write\` and \`attestations: write\` on this job`);
    }
    // Job-level gate (#2462): a publishing job, and every job it needs, may not tolerate
    // failure, and the publishing job may only run when every needed job SUCCEEDED, so a
    // failed or skipped build/signing job can never be published around.
    if (publishesBinaryAssets(job)) for (const d of jobGateViolations(doc.jobs, name)) why.push(`${name}: ${d}`);
    // Jobs that feed a publisher (a build leg downloading sources) must also fail on a digest
    // mismatch, or a tampered input is built into a binary that is then validly attested.
    if (!publishesBinaryAssets(job) && publishesBinaryAssets(text))
      for (const { obj } of jobSteps(jobRec)) {
        const ref = downloadRef(obj);
        if (ref === undefined) continue;
        for (const d of downloadStepViolations(obj, ref)) why.push(`${name}: ${d}`);
      }
    // Release write access belongs to the publishing job: a build leg must not hold it,
    // whether inherited from the workflow or granted in its own block.
    if (!publishesBinaryAssets(job) && publishesBinaryAssets(text) && grants(perms, 'contents'))
      why.push(/^ {4}permissions:/m.test(job)
        ? `${name}: grants \`contents: write\` but does not publish; grant it only on the publishing job`
        : `${name}: inherits workflow-level \`contents: write\`; grant it only on the publishing job`);
    if (/\baws s3(?:api)?\b/.test(job)) {
      const creds = /uses:\s*aws-actions\/configure-aws-credentials@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      if (!creds || !/role-to-assume:/.test(creds[1]))
        why.push(`${name}: touches S3 without OIDC role assumption (configure-aws-credentials role-to-assume)`);
      else if (/aws-(access-key-id|secret-access-key|session-token):/.test(creds[1]))
        why.push(`${name}: assumes the S3 role with static keys instead of OIDC`);
      if (!grants(perms, 'id-token')) why.push(`${name}: S3 OIDC role assumption needs \`id-token: write\` on this job`);
      // The role trust is scoped to a protected environment, not just a tag glob.
      if (!/^ {4}environment:\s*\S/m.test(job)) why.push(`${name}: S3 publish job must run in a protected \`environment:\``);
    }
    // Cross-repo writes to the plugin repo use a GitHub App token scoped to it.
    if (/\bPLUGIN_REPO\b|c8ctl-plugin-nano/.test(job) && /GH_TOKEN:/.test(job)) {
      const app = /- name:[^\n]*\n\s+id:\s*([\w-]+)\s*\n\s+uses:\s*actions\/create-github-app-token@[^\n]*\n((?:\s{8,}[^\n]*\n?)*)/.exec(job);
      const scoped = app && /repositories:\s*c8ctl-plugin-nano\b/.test(app[2]);
      // Every *GH_TOKEN is the App token, except ATTEST_GH_TOKEN, which only
      // reads THIS repo's attestations and must be the workflow's own token.
      const tokens = [...job.matchAll(/\b(\w*)GH_TOKEN:\s*([^\n]*)/g)].map((m) => [m[1], m[2].trim()]);
      const ok = ([pre, t]) => (pre === 'ATTEST_' ? t === '${{ github.token }}' : t === `\${{ steps.${app?.[1]}.outputs.token }}`);
      if (!scoped || !tokens.every(ok))
        why.push(`${name}: plugin-repo writes must use a create-github-app-token output scoped to c8ctl-plugin-nano`);
      // A dedicated App: the shared release-automation key must not grant plugin writes.
      if (app && /secrets\.RELEASE_APP_PRIVATE_KEY\b|^\s*app-id:/m.test(app[2]))
        why.push(`${name}: plugin-repo token must come from the dedicated plugin-release App (client-id), not the shared RELEASE_APP key`);
    }
  }
  // No static cloud key and no long-lived token of any name (the default GITHUB_TOKEN is per-run).
  why.push(...staticCredentialViolations(text));
  if (CLOBBER.test(joinContinuations(text)))
    why.push('overwrites published release assets with --clobber');
  return why;
}

/** Why a text disables npm provenance (empty when it does not). */
export function provenanceViolations(text) {
  return /NPM_CONFIG_PROVENANCE\s*[:=]\s*["']?(?:\$\{\{\s*)?false\b|--provenance=false\b|--no-provenance\b|"provenance"\s*:\s*false\b/.test(text)
    ? ['disables npm provenance']
    : [];
}

/** Every published npm manifest in the repo (publishConfig can disable provenance too). */
function npmManifests() {
  const out = [];
  const walk = (dir, rel, depth) => {
    for (const e of readdirSync(dir, { withFileTypes: true })) {
      if (e.name === 'node_modules' || e.name.startsWith('.') || e.name === 'target') continue;
      const p = join(dir, e.name);
      const r = rel ? `${rel}/${e.name}` : e.name;
      if (e.isDirectory() && depth < 3) walk(p, r, depth + 1);
      else if (e.isFile() && /^(pkg\.)?package\.json$/.test(e.name)) out.push({ file: r, text: readFileSync(p, 'utf8') });
    }
  };
  walk(root, '', 0);
  return out;
}

const NPM_PUBLISH = /\bnpm publish\b|scripts\/bojtos-release\.mjs/;
/** Explicit npm provenance flags on a command: last one wins, like npm's parser. */
/** One npm publish invocation: the command up to the next shell separator or line end. */
const PUBLISH_INVOCATION = /(?:\bnpm publish\b|scripts\/bojtos-release\.mjs)[^\n;|&]*/g;
const PROVENANCE_FLAG = /--(no-)?provenance(?:=(\S+))?(?=\s|$)/g;

/** The NPM_CONFIG_PROVENANCE value set in an env block, or undefined when unset. */
export function envProvenance(block) {
  const m = /NPM_CONFIG_PROVENANCE\s*:\s*([^\n]*)/.exec(block);
  if (!m) return undefined;
  const v = m[1].trim().replace(/^\$\{\{\s*(.*?)\s*\}\}$/, '$1').replace(/^["']|["']$/g, '').toLowerCase();
  return v === 'true';
}

/**
 * Is provenance effectively on for EVERY npm publish invocation in a step? Each invocation is
 * judged on its own flags (last wins), falling back to the env: step, then job, then workflow
 * (first defined wins). A flag on one publish never covers a sibling publish in the same step.
 */
export function stepProvenance(step) {
  const stepEnv = /^ {8}env:[^\n]*\n((?: {10,}[^\n]*\n?)*)/m.exec(step.text)?.[0] ?? '';
  const inlineEnv = /^ {6}- env:[^\n]*\n((?: {10,}[^\n]*\n?)*)/m.exec(step.text)?.[0] ?? '';
  let env = false;
  for (const b of [stepEnv || inlineEnv, step.jobEnv, step.wfEnv]) {
    const v = envProvenance(b);
    if (v !== undefined) { env = v; break; }
  }
  const cmds = [...step.text.matchAll(PUBLISH_INVOCATION)].map((m) => m[0]);
  if (!cmds.length) return env;
  return cmds.every((cmd) => {
    let flag;
    for (const m of cmd.matchAll(PROVENANCE_FLAG)) flag = !m[1] && (m[2] === undefined || m[2].toLowerCase() === 'true');
    return flag ?? env;
  });
}

/** Every step of every job: {job, text, jobEnv, preamble}. */
export function splitSteps(text) {
  const { preamble, jobs } = splitJobs(text);
  const out = [];
  for (const { name, text: job } of jobs) {
    const lines = job.split('\n');
    const at = lines.findIndex((l) => /^ {4}steps:\s*$/.test(l));
    const head = at < 0 ? job : lines.slice(0, at).join('\n');
    const jobEnv = /^ {4}env:[^\n]*\n((?: {6,}[^\n]*\n?)*)/m.exec(`${head}\n`)?.[0] ?? '';
    if (at < 0) continue;
    for (const l of lines.slice(at + 1)) {
      if (/^ {6}- /.test(l)) out.push({ job: name, text: `${l}\n`, jobEnv });
      else if (out.length && out[out.length - 1].job === name) out[out.length - 1].text += `${l}\n`;
    }
  }
  const wfEnv = /^env:[^\n]*\n((?: +[^\n]*\n?)*)/m.exec(`${preamble}\n`)?.[0] ?? '';
  return out.map((s) => ({ ...s, wfEnv }));
}

/** Why an npm publishing step lacks provenance in its effective env (step, then job, then workflow). */
export function npmPublishViolations(raw) {
  const why = [];
  const { text, errors } = parseWorkflow(raw);
  if (errors.length) return errors;
  for (const s of splitSteps(text)) {
    if (!NPM_PUBLISH.test(s.text)) continue;
    if (!stepProvenance(s))
      why.push(`${s.job}: npm publish step does not enable provenance`);
  }
  return why;
}

const GOOD = [
  'permissions:',
  '  contents: read',
  'jobs:',
  '  publish:',
  '    environment: release',
  '    permissions:',
  '      id-token: write',
  '      attestations: write',
  '    steps:',
  '      - run: (cd dist && sha256sum -- * > SHA256SUMS)',
  '      - uses: actions/attest-build-provenance@v3',
  '        with:',
  '          subject-checksums: dist/SHA256SUMS',
  '      - run: scripts/verify-release-dir.sh dist .github/workflows/w.yml',
  '      - name: Mint',
  '        id: plugin-token',
  '        uses: actions/create-github-app-token@v3',
  '        with:',
  '          repositories: c8ctl-plugin-nano',
  '      - uses: aws-actions/configure-aws-credentials@v5',
  '        with:',
  '          role-to-assume: ${{ vars.ROLE }}',
  '      - env:',
  '          GH_TOKEN: ${{ steps.plugin-token.outputs.token }}',
  '        run: scripts/publish-release-assets.sh "$PLUGIN_REPO" v1 dist t n',
  '      - run: scripts/verify-published-release.sh "$PLUGIN_REPO" v1 "$RUNNER_TEMP/published" .github/workflows/w.yml dist/SHA256SUMS',
  '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x',
].join('\n');

test('binaryViolations: a clean publish job passes', () => {
  assert.deepEqual(binaryViolations(GOOD), []);
});

test('binaryViolations: an unverifiable, credentialed publish is flagged', () => {
  const bad = [
    'env:',
    '  AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}',
    'jobs:',
    '  publish:',
    '    steps:',
    '      - env: { GH_TOKEN: "${{ secrets.C8CTL_PLUGIN_REPO_TOKEN }}" }',
    '        run: gh release upload binaries dist/* --repo "$PLUGIN_REPO" --clobber',
    '      - run: aws s3 cp dist/x s3://b/x',
  ].join('\n');
  const why = binaryViolations(bad).join('\n');
  for (const re of [/SHA256SUMS file/, /attest-build-provenance/, /attestations: write/, /role-to-assume/,
    /S3 OIDC role assumption needs/, /protected `environment:`/, /create-github-app-token/, /static AWS access key/, /C8CTL_PLUGIN_REPO_TOKEN/, /--clobber/])
    assert.match(why, re);
});

test('binaryViolations: safeguards in a sibling job do not cover the publishing job', () => {
  // Checksum + attestation live in `sign`; the upload in `upload` has neither.
  const twoJobs = [
    'jobs:',
    '  sign:',
    '    permissions:',
    '      id-token: write',
    '      attestations: write',
    '    steps:',
    '      - run: (cd dist && sha256sum -- * > SHA256SUMS)',
    '      - uses: actions/attest-build-provenance@v3',
    '        with:',
    '          subject-checksums: dist/SHA256SUMS',
    '  upload:',
    '    steps:',
    '      - run: gh release upload v1 dist/*',
  ].join('\n');
  const why = binaryViolations(twoJobs).join('\n');
  assert.match(why, /upload: publishes binaries without writing a SHA256SUMS/);
  assert.match(why, /upload: publishes binaries without actions\/attest-build-provenance/);
  assert.match(why, /upload: attestation needs/);
});

test('binaryViolations: a checksum check is not a manifest writer; attestation must cover SHA256SUMS', () => {
  const t = GOOD.replace('sha256sum -- * > SHA256SUMS', 'sha256sum --check SHA256SUMS > log')
    .replace('subject-checksums: dist/SHA256SUMS', 'subject-path: dist/a.bin');
  const why = binaryViolations(t).join('\n');
  assert.match(why, /without writing a SHA256SUMS/);
  assert.match(why, /does not cover the files listed in SHA256SUMS/);
});

test('binaryViolations: S3 role assumed with static keys or without id-token is flagged', () => {
  const keys = GOOD.replace('role-to-assume: ${{ vars.ROLE }}',
    'role-to-assume: ${{ vars.ROLE }}\n          aws-access-key-id: ${{ vars.K }}\n          aws-secret-access-key: ${{ vars.S }}');
  assert.match(binaryViolations(keys).join('\n'), /static keys instead of OIDC/);
  const noOidc = GOOD.replace('      id-token: write\n', '');
  assert.match(binaryViolations(noOidc).join('\n'), /S3 OIDC role assumption needs/);
});

test('binaryViolations: a PAT under any other name is flagged for plugin writes', () => {
  const pat = GOOD.replace('GH_TOKEN: ${{ steps.plugin-token.outputs.token }}', 'GH_TOKEN: ${{ secrets.SOME_OTHER_PAT }}');
  const why = binaryViolations(pat).join('\n');
  assert.match(why, /SOME_OTHER_PAT/);
  assert.match(why, /create-github-app-token output scoped/);
  const shared = GOOD.replace('repositories: c8ctl-plugin-nano',
    'repositories: c8ctl-plugin-nano\n          app-id: ${{ vars.RELEASE_APP_ID }}\n          private-key: ${{ secrets.RELEASE_APP_PRIVATE_KEY }}');
  assert.match(binaryViolations(shared).join('\n'), /dedicated plugin-release App/);
  const unscoped = GOOD.replace('repositories: c8ctl-plugin-nano', 'repositories: other');
  assert.match(binaryViolations(unscoped).join('\n'), /scoped to c8ctl-plugin-nano/);
});

test('npmPublishViolations: provenance on a sibling step does not cover the publish step', () => {
  const wf = (extra) => ['jobs:', '  publish:', ...extra, '    steps:',
    '      - name: Build', '        env:', "          NPM_CONFIG_PROVENANCE: 'true'", '        run: npm run build',
    '      - name: Publish a', '        env:', "          NPM_CONFIG_PROVENANCE: 'true'", '        run: npm publish',
    '      - name: Publish b', '        run: npm publish --access public'].join('\n');
  assert.match(npmPublishViolations(wf([])).join('\n'), /publish: npm publish step does not enable provenance/);
  assert.equal(npmPublishViolations(wf([])).length, 1);
  assert.deepEqual(npmPublishViolations(wf(['    env:', "      NPM_CONFIG_PROVENANCE: 'true'"])), []);
  assert.deepEqual(npmPublishViolations(`env:\n  NPM_CONFIG_PROVENANCE: 'true'\n${wf([])}`), []);
});

test('npmPublishViolations: the nearest setting wins and command flags override env', () => {
  const wf = (stepEnv, run) => ["env:", "  NPM_CONFIG_PROVENANCE: 'true'", 'jobs:', '  publish:', '    steps:',
    '      - name: Publish', ...stepEnv, `        run: ${run}`].join('\n');
  assert.deepEqual(npmPublishViolations(wf([], 'npm publish')), []);
  for (const v of ['${{ false }}', "'false'", 'false'])
    assert.equal(npmPublishViolations(wf(['        env:', `          NPM_CONFIG_PROVENANCE: ${v}`], 'npm publish')).length, 1, v);
  assert.equal(npmPublishViolations(wf([], 'npm publish --no-provenance')).length, 1);
  assert.equal(npmPublishViolations(wf([], 'npm publish --provenance=false')).length, 1);
  assert.deepEqual(npmPublishViolations(wf(['        env:', "          NPM_CONFIG_PROVENANCE: 'false'"], 'npm publish --provenance')), []);
  const jobOff = ["env:", "  NPM_CONFIG_PROVENANCE: 'true'", 'jobs:', '  publish:', '    env:',
    '      NPM_CONFIG_PROVENANCE: ${{ false }}', '    steps:', '      - run: npm publish'].join('\n');
  assert.equal(npmPublishViolations(jobOff).length, 1);
});

test('binaryViolations: an S3-only binary publish needs SHA256SUMS + attestation, in order', () => {
  const s3Only = [
    'jobs:', '  publish:', '    environment: release', '    permissions:', '      id-token: write', '    steps:',
    '      - uses: aws-actions/configure-aws-credentials@v5', '        with:', '          role-to-assume: r',
    '      - run: aws s3 cp dist/x s3://b/x',
  ].join('\n');
  const why = binaryViolations(s3Only).join('\n');
  assert.match(why, /without writing a SHA256SUMS/);
  assert.match(why, /without actions\/attest-build-provenance/);
  // S3 mirror moved above signing: the order check sees it.
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  const mirrorFirst = GOOD.replace(mirror, '')
    .replace("      - run: (cd dist && sha256sum -- * > SHA256SUMS)", `${mirror}\n      - run: (cd dist && sha256sum -- * > SHA256SUMS)`);
  assert.match(binaryViolations(mirrorFirst).join('\n'), /written, then attested, before any asset is published/);
});

test('binaryViolations: a skipped or failure-tolerant signing step is flagged', () => {
  const at = '      - uses: actions/attest-build-provenance@v3\n';
  for (const extra of ["        if: ${{ env.SIGN == 'yes' }}\n", '        continue-on-error: true\n']) {
    const bad = GOOD.replace(at, at + extra);
    assert.match(binaryViolations(bad).join('\n'), /attestation step must not be conditional/);
    // Same key written first on the step item.
    const first = GOOD.replace(at, `      - ${extra.trim()}\n        uses: actions/attest-build-provenance@v3\n`);
    assert.match(binaryViolations(first).join('\n'), /attestation step must not be conditional/);
  }
});

test('binaryViolations: a publish step overriding the success() gate is flagged', () => {
  const pub = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  for (const cond of ['always()', '${{ failure() }}', '!cancelled()', '${{ !success() }}', '! success()', '>-\n          ${{ always() }}', 'success() || always()', '${{ success() || github.ref == \'refs/heads/main\' }}', 'success() == false', '${{ success() != true }}', 'success() && x || true', 'github.ref == \'x\' || success()', 'Always()', '${{ FAILURE() }}', '!Cancelled()', 'Success() || always()', 'SUCCESS() && ALWAYS()']) {
    for (const bad of [GOOD.replace(pub, `${pub}\n        if: ${cond}`), GOOD.replace(pub, `      - if: ${cond}\n        run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x`)])
      // A leading `!` is a YAML tag, rejected before the condition is judged.
      assert.match(binaryViolations(bad).join('\n'), /may only use `success\(\)`|explicit YAML tag/, cond);
  }
  for (const ok of ['success()', '${{ success() && github.ref == \'refs/heads/main\' }}', '>-\n          success()'])
    assert.deepEqual(binaryViolations(GOOD.replace(pub, `${pub}\n        if: ${ok}`)), [], ok);
});

test('keepsSuccessGate: judges the decoded condition (#2462)', () => {
  for (const cond of ['always()', '${{ !success() }}', 'success() || always()', { a: 1 }, ['success()']])
    assert.equal(keepsSuccessGate(cond), false, JSON.stringify(cond));
  for (const ok of [undefined, true, 'success()', "${{ success() && !contains(github.ref, 'x') }}", '${{ success() && a != b }}', ''])
    assert.equal(keepsSuccessGate(ok), true, JSON.stringify(ok));
});

test('YAML spellings decode before the gate is judged: escapes, quotes, block scalars (#2462)', () => {
  const pub = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  // Escaped keys and escaped condition text decode to `if: always()`.
  for (const line of ['"\\u0069f": always()', '"\\x69f": "always\\u0028\\u0029"', "'if': \"\\x61lways()\"", 'if: >-\n          github.ref_type == \'tag\'\n\n          || always()'])
    assert.match(binaryViolations(GOOD.replace(pub, `${pub}\n        ${line}`)).join('\n'), /may only use `success\(\)`/, line);
  // Unknown once decoded (trailing space): fail closed.
  assert.match(binaryViolations(GOOD.replace('  publish:\n', '  publish:\n    "continue-on-error\\u0020": true\n')).join('\n'), /key this guard does not know/);
  assert.match(binaryViolations(GOOD.replace('  publish:\n', '  publish:\n    "\\x6eeeds": true\n')).join('\n'), /`needs:` value this guard cannot parse/);
  assert.match(binaryViolations(GOOD.replace('  publish:\n', '  publish:\n    "continue-on-\\x65rror": true\n')).join('\n'), /must not set `continue-on-error:`/);
  assert.match(binaryViolations(GOOD.replace(pub, `${pub}\n        timeout: 5`)).join('\n'), /step key this guard does not know: "timeout"/);
  assert.match(binaryViolations(GOOD.replace('  publish:\n', '  publish:\n    if: [always()]\n')).join('\n'), /may only use `success\(\)`/);
  assert.match(binaryViolations(`${GOOD}\n    bad: [`).join('\n'), /does not parse as YAML/);
  assert.match(binaryViolations(GOOD.replace('  publish:\n', '  "pub.lish":\n')).join('\n'), /name this guard cannot check/);
  assert.deepEqual(binaryViolations(GOOD), []);
});

test('binaryViolations: anchors, aliases, merge keys and tags on a publishing job are rejected (#2462)', () => {
  const pub = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  // A merge key pulls `if: always()` in from an anchored map: the condition never appears on the job.
  const merged = `x-gate: &gate\n  if: always()\n${GOOD.replace('  publish:\n', '  publish:\n    <<: *gate\n')}`;
  const why = binaryViolations(merged).join('\n');
  assert.match(why, /publish: uses a YAML merge key/);
  assert.match(why, /publish: uses a YAML alias \(\*gate\)/);
  assert.match(why, /uses a YAML anchor \(&gate\)/);
  assert.match(binaryViolations(GOOD.replace(pub, `${pub}\n        if: &g always()`)).join('\n'), /publish: uses a YAML anchor \(&g\)/);
  assert.match(binaryViolations(GOOD.replace(pub, `${pub}\n        if: !!str always()`)).join('\n'), /publish: uses an explicit YAML tag/);
  // A sibling non-publishing job may share anchors without tripping the publish rules.
  const sibling = GOOD.replace('jobs:\n', 'jobs:\n  lint:\n    if: &g github.ref_type == \'tag\'\n    steps:\n      - run: make\n  test:\n    if: *g\n    steps:\n      - run: make\n');
  assert.deepEqual(binaryViolations(sibling), []);
});

test('binaryViolations: build legs must not inherit workflow-level contents: write', () => {
  const bad = GOOD.replace('  contents: read', '  contents: write')
    .replace('jobs:\n', 'jobs:\n  build:\n    steps:\n      - run: make\n');
  assert.match(binaryViolations(bad).join('\n'), /build: inherits workflow-level `contents: write`/);
});

test('npmPublishViolations: each publish in a step is judged on its own flags', () => {
  const wf = (run) => ['jobs:', '  publish:', '    steps:', '      - name: Publish', '        run: |',
    ...run.map((r) => `          ${r}`)].join('\n');
  assert.equal(npmPublishViolations(wf(['npm publish ./a', 'npm publish ./b --provenance'])).length, 1);
  assert.equal(npmPublishViolations(wf(['npm publish ./a && npm publish ./b --provenance'])).length, 1);
  assert.deepEqual(npmPublishViolations(wf(['npm publish ./a --provenance', 'npm publish ./b --provenance'])), []);
  const envOn = ['env:', "  NPM_CONFIG_PROVENANCE: 'true'", wf(['npm publish ./a', 'npm publish ./b --no-provenance'])].join('\n');
  assert.equal(npmPublishViolations(envOn).length, 1);
});

test('binaryViolations: a build job granting itself contents: write is flagged', () => {
  const bad = GOOD.replace('jobs:\n', 'jobs:\n  build:\n    permissions:\n      contents: write\n    steps:\n      - run: make\n');
  assert.match(binaryViolations(bad).join('\n'), /build: grants `contents: write` but does not publish/);
  const allWrite = GOOD.replace('jobs:\n', 'jobs:\n  build:\n    permissions: write-all\n    steps:\n      - run: make\n');
  assert.match(binaryViolations(allWrite).join('\n'), /build: grants `contents: write` but does not publish/);
  const readOnly = GOOD.replace('jobs:\n', 'jobs:\n  build:\n    permissions:\n      contents: read\n    steps:\n      - run: make\n');
  assert.deepEqual(binaryViolations(readOnly), []);
});

test('binaryViolations: artifact downloads must fail on digest mismatch and be verified complete', () => {
  const sums = '      - run: (cd dist && sha256sum -- * > SHA256SUMS)\n';
  const dl = (ref, extra = []) => ['      - uses: actions/download-artifact@' + ref, '        with:', '          path: dist',
    '          pattern: x-*', ...extra].join('\n') + '\n';
  const verify = '      - run: scripts/verify-release-artifacts.sh dist\n';
  const v8 = '9000827ccba6bdab643e8b6fd33ac0654aef8333';
  assert.deepEqual(binaryViolations(GOOD.replace(sums, dl(v8) + verify + sums)), []);
  assert.deepEqual(binaryViolations(GOOD.replace(sums, dl('v8', ['          digest-mismatch: error']) + verify + sums)), []);
  assert.match(binaryViolations(GOOD.replace(sums, dl('37930b1c2abaa49bbe596cd826c3c89aef350131') + verify + sums)).join('\n'), /does not fail on a digest mismatch/);
  assert.match(binaryViolations(GOOD.replace(sums, dl('v7') + verify + sums)).join('\n'), /does not fail on a digest mismatch/);
  for (const mode of ['warn', "'ignore'", 'info'])
    assert.match(binaryViolations(GOOD.replace(sums, dl(v8, [`          digest-mismatch: ${mode}`]) + verify + sums)).join('\n'), /digest-mismatch: error/, mode);
  // Quoted or spaced `with:` keys are the same YAML key and must not bypass the checks.
  for (const k of ["'digest-mismatch':", '"digest-mismatch":', 'digest-mismatch :'])
    assert.match(binaryViolations(GOOD.replace(sums, dl(v8, [`          ${k} warn`]) + verify + sums)).join('\n'), /digest-mismatch: error/, k);
  for (const k of ['"pattern":', "'pattern':", 'pattern :']) {
    const dlq = dl(v8).replace('          pattern:', `          ${k}`);
    assert.match(binaryViolations(GOOD.replace(sums, dlq + sums)).join('\n'), /verified complete/, k);
  }
  assert.match(binaryViolations(GOOD.replace(sums, dl(v8) + sums)).join('\n'), /verified complete/);
  assert.match(binaryViolations(GOOD.replace(sums, dl(v8) + sums + verify)).join('\n'), /verified complete/);
  for (const key of ['if: always()', 'continue-on-error: true']) {
    const dlBad = dl(v8).replace('        with:', `        ${key}\n        with:`);
    assert.match(binaryViolations(GOOD.replace(sums, dlBad + verify + sums)).join('\n'), /artifact download must not be conditional/, key);
    const vBad = verify + `        ${key}\n`;
    assert.match(binaryViolations(GOOD.replace(sums, dl(v8) + vBad + sums)).join('\n'), /artifact-set check must not be conditional/, key);
  }
});

test('verify-release-artifacts: the downloaded set must equal the run\'s Build legs', () => {
  const run = (jobs, files) => {
    const tmp = mkdtempSync(join(tmpdir(), 'vra-'));
    const bin = join(tmp, 'bin'), dist = join(tmp, 'dist');
    mkdirSync(bin); mkdirSync(dist);
    writeFileSync(join(bin, 'gh'), `#!/usr/bin/env bash\nprintf '%s\\n' ${jobs.map((j) => JSON.stringify(j)).join(' ')} | sed -n 's/^Build //p'\n`, { mode: 0o755 });
    for (const f of files) writeFileSync(join(dist, f), f);
    const r = spawnSync('bash', [join(dirname(fileURLToPath(import.meta.url)), 'verify-release-artifacts.sh'), dist],
      { env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, GITHUB_REPOSITORY: 'o/r', GITHUB_RUN_ID: '1', GITHUB_RUN_ATTEMPT: '1' }, encoding: 'utf8' });
    rmSync(tmp, { recursive: true, force: true });
    return r.status;
  };
  const jobs = ['Generate', 'Build a', 'Build b.exe', 'Attach'];
  assert.equal(run(jobs, ['a', 'b.exe']), 0);
  assert.equal(run(jobs, ['a', 'b.exe', 'SHA256SUMS']), 1, 'a downloaded SHA256SUMS fails (it would be hashed into the new manifest)');
  assert.equal(run(jobs, ['a']), 1, 'a missing platform fails');
  assert.equal(run(jobs, ['a', 'b.exe', 'c']), 1, 'an unexpected file fails');
  assert.equal(run(['Attach'], []), 1, 'no build legs fails closed');
});

test('binaryViolations: attestation after the upload is flagged', () => {
  const reordered = GOOD.replace(
    "      - uses: actions/attest-build-provenance@v3\n        with:\n          subject-checksums: dist/SHA256SUMS\n", '')
    .replace("      - run: aws s3 cp", "      - uses: actions/attest-build-provenance@v3\n        with:\n          subject-checksums: dist/SHA256SUMS\n      - run: aws s3 cp");
  assert.match(binaryViolations(reordered).join('\n'), /written, then attested, before any asset is published/);
});

test('binaryViolations: gh release create with files counts as a publish', () => {
  assert.equal(releaseCreateAttachesAssets('gh release create v1 dist/a.bin --repo o/r --title t'), true);
  assert.equal(releaseCreateAttachesAssets('gh release create "$tag" --repo o/r --draft --title "a b" --notes n'), false);
  const bad = ['jobs:', '  rel:', '    steps:', '      - run: gh release create v1 dist/* --notes x'].join('\n');
  assert.equal(publishesBinaryAssets(bad), true);
  assert.match(binaryViolations(bad).join('\n'), /rel: publishes binaries without writing a SHA256SUMS/);
});

test('binaryViolations: --clobber on a continuation line is flagged', () => {
  const multi = ['jobs:', '  up:', '    steps:', '      - run: |', '          gh release upload v1 dist/a \\',
    '            --repo o/r \\', '            --clobber'].join('\n');
  assert.match(binaryViolations(stripComments(multi)).join('\n'), /--clobber/);
  assert.match(binaryViolations(multi).join('\n'), /--clobber/);
  assert.equal(CLOBBER.test(stripComments('gh release upload v1 a \\\n  --clobber')), true);
});

test('provenanceViolations: disabling provenance is flagged', () => {
  assert.equal(provenanceViolations("NPM_CONFIG_PROVENANCE: 'false'").length, 1);
  assert.equal(provenanceViolations('env: { ...process.env, NPM_CONFIG_PROVENANCE: "false" }').length, 1);
  assert.equal(provenanceViolations('"publishConfig": { "provenance": false }').length, 1);
  assert.equal(provenanceViolations('run: npm publish --no-provenance').length, 1);
  assert.equal(provenanceViolations('NPM_CONFIG_PROVENANCE: ${{ false }}').length, 1);
  assert.deepEqual(provenanceViolations("NPM_CONFIG_PROVENANCE: 'true'"), []);
});

test('every binary publish is checksummed, attested, and free of long-lived credentials', () => {
  // Non-vacuous: both binary trains must still be recognised as publishing.
  const publishing = workflows().filter(({ text }) => publishesBinaryAssets(text)).map(({ file }) => file);
  assert.deepEqual(publishing.sort(), ['publish-c8ctl-binaries.yml']);
  const offenders = workflows().flatMap(({ file, raw }) => binaryViolations(raw).map((w) => `${file}: ${w}`));
  for (const { file, text } of RELEASE_SCRIPTS) {
    if (CLOBBER.test(text)) offenders.push(`${file}: overwrites release assets with --clobber`);
    for (const w of staticCredentialViolations(text)) offenders.push(`${file}: ${w}`);
  }
  assert.deepEqual(offenders, []);
});

test('every npm publish workflow enables provenance; manifests do not force it (local bootstrap)', () => {
  const missing = workflows().flatMap(({ file, raw }) => npmPublishViolations(raw).map((w) => `${file}: ${w}`));
  assert.deepEqual(missing, []);
  // Non-vacuous: the npm trains are still recognised as publishing.
  assert.ok(workflows().filter(({ text }) => splitSteps(text).some((s) => NPM_PUBLISH.test(s.text))).length >= 5);
  // npm rejects provenance outside a supported CI provider, so forcing it in a
  // manifest or release script breaks the documented local first publish.
  const forced = [...RELEASE_SCRIPTS, ...npmManifests()]
    .filter(({ text }) => /NPM_CONFIG_PROVENANCE\s*[:=]\s*["']?true\b|"provenance"\s*:\s*true\b/.test(text))
    .map(({ file }) => file);
  assert.deepEqual(forced, []);
});

test('no workflow or release script disables npm provenance', () => {
  const offenders = [...workflows(), ...RELEASE_SCRIPTS, ...npmManifests()].flatMap(({ file, text }) =>
    provenanceViolations(text).map((w) => `${file}: ${w}`),
  );
  assert.deepEqual(offenders, []);
});

// Portability (#2403): the script and its fixture tests run on macOS (BSD
// userland) as well as Linux CI, so GNU-only constructs are banned.
// Each pattern scans the rest of one simple command (up to `;`, `|`, `&` or a
// newline, after backslash continuations are joined), so a banned option is
// caught after other options, inside a combined flag group (`-Pn`) or with an
// attached argument (`-i''`, `-i.bak`). Quoted text is masked first, so a `|`
// or `;` inside an argument (`sed -e 's|a|b|' -i f`) is not a command boundary.
const ARGS = String.raw`[^\n;|&]*\s`;
const GNU_ONLY = [
  [new RegExp(String.raw`\bfind\b${ARGS}-printf\b`), 'find -printf'],
  [new RegExp(String.raw`\bsed\b${ARGS}(?:-[a-zA-Z]*i|--in-place\b)`), 'sed -i (in-place differs between GNU and BSD)'],
  [new RegExp(String.raw`\breadlink\b${ARGS}(?:-[a-zA-Z]*f|--canonicalize\b)`), 'readlink -f'],
  [new RegExp(String.raw`\bstat\b${ARGS}(?:-[a-zA-Z]*c|--format\b|--printf\b)`), 'stat -c'],
  [new RegExp(String.raw`\bdate\b${ARGS}(?:-[a-zA-Z]*d|--date\b)`), 'date -d'],
  [new RegExp(String.raw`\bgrep\b${ARGS}(?:-[a-zA-Z]*P|--perl-regexp\b)`), 'grep -P'],
];
// A small shell lexer for the portability guard (#2658). It works on the WHOLE
// script, not line by line, so a quoted string or a `$(...)` substitution that
// spans several lines is handled as one shell word. It returns the script with
// literal text masked, plus every command substitution body as its own segment:
// - backslash-newline continuations are removed (unquoted and inside double
//   quotes, never inside single quotes), as the shell does before splitting words;
// - literal quoted text is masked, newlines included (a newline inside quotes
//   is part of the word, not a command boundary): a quoted or escaped
//   `|`/`;`/`&`/`#`/newline,
//   or a banned option mentioned only inside a string (`echo 'do not use sed
//   -i'`), is neither a command boundary nor a finding;
// - a quoted word in option position keeps its option prefix (`'-P'`, `"-i"`,
//   `-n'P'`, `'--date=1 day ago'` -> `--date=` + masked value, `"-i$(x)"` ->
//   `-i` + masked rest), since the shell passes it as that option; any other
//   quoted word (`'grep'`) stays masked, so printed words never look like a command;
// - command substitutions (`$(...)`, backticks), also inside double quotes, run:
//   each body is lexed by this same lexer (so quotes, escapes, comments and
//   here-documents inside it cannot end it early) and inspected as its own
//   segment, while the enclosing command sees the expansion as one word;
// - comments (`#` at a word start, outside quotes) are blanked;
// - a here-string (`<<<`) is not a here-document;
// - here-document delimiters are whole shell words (`END-OF-TEXT`, `'EOF'`), and
//   bodies are kept line by line as code (conservative: a body may be piped to a
//   shell), with quotes in a body never spanning lines.
const WORD_BREAK = /[\s;|&()<>]/;
const EXPANSION = '__'; // what the enclosing command sees for a substitution
const HEREDOC = /^<<(-?)[ \t]*((?:'[^']*'|"[^"]*"|\\.|[^\s;|&()<>'"\\])+)/;
// The delimiter a here-document word names: every quoted/escaped fragment, dequoted.
const heredocDelimiter = (w) => w.replace(/'([^']*)'|"([^"]*)"|\\(.)/g, (_, a, b, c) => a ?? b ?? c);
const CASE_WORD = /^(case|in|esac)(?=[\s;|&()]|$)/;
function lexShell(text, start = 0, inSubst = false) {
  let out = '', i = start, depth = 0;
  const n = text.length;
  const heredocs = [], segs = [];
  // `case` nesting: 'word' (before `in`), 'pattern' (an arm's `)` ends it, not a
  // substitution) or 'body' (until `;;`/`;&`/`;;&`).
  const cases = [];
  // Word starts are judged on the lexed output (continuations already joined),
  // so `foo\<newline>#bar` is one word; an escaped blank is not a break.
  let escapedAt = -1;
  // Output offsets of backslash-escaped characters: an escaped word (`\\if`) is
  // an ordinary command name, never a reserved word.
  const escapedChars = new Set();
  const atWordStart = () => out.length === 0 || (out.length !== escapedAt && /[\s;|&()]/.test(out[out.length - 1]));
  // Command position: only there is `case`/`esac` a reserved word, not an argument.
  const atCommandStart = () => {
    const m = /(?:^|[\n;|&()])[ \t]*((?:[a-z]+|[{!])[ \t]+)?$/.exec(out);
    if (!m) return false;
    if (!m[1]) return true;
    const at = m.index + m[0].length - m[1].length;
    for (let k = at; k < at + m[1].length; k++) if (escapedChars.has(k)) return false;
    return /^(then|do|else|elif|if|while|until|[{!])[ \t]/.test(m[1]);
  };
  const blank = (s) => s.replace(/[\s\S]/g, '_');
  // The option prefix a quoted word contributes, given the (already emitted)
  // unquoted start of its word: `-` + word chars (+ `=`), the rest masked.
  const optionPrefix = (content) => {
    let w = out.length;
    while (w > 0 && !WORD_BREAK.test(out[w - 1])) w--;
    const word = out.slice(w);
    const m = word === '' ? /^-[-\w]*=?/.exec(content) : word.startsWith('-') ? /^[-\w]*=?/.exec(content) : null;
    return m ? m[0] : '';
  };
  const quoted = (content) => { const p = optionPrefix(content); return p + blank(content.slice(p.length)); };
  const keep = (r) => { segs.push(r.out, ...r.segs); };
  // `$(` at i: lex the body up to its matching `)`.
  const substitution = () => { const r = lexShell(text, i + 2, true); keep(r); i = r.end; };
  // A backtick at i: the body runs to the next unescaped backtick.
  const backtick = () => {
    let k = i + 1;
    while (k < n && text[k] !== '`') k += text[k] === '\\' ? 2 : 1;
    keep(lexShell(text.slice(i + 1, Math.min(k, n))));
    i = Math.min(k + 1, n);
  };
  while (i < n) {
    const c = text[i];
    if (c === '\\' && text[i + 1] === '\n') i += 2;
    else if (c === '\\' && i + 1 < n) {
      // An escaped character is literal: a word character passes through
      // dequoted (`\-i` is `-i`, `\/` is `/`, `\.` is `.`, `\=` is `=`, so a path
      // `/usr/bin\/sed` still names `sed` and `--in-place\=.bak` is still an option), anything else (`\;`, `\|`, `\&`, `\#`) is masked
      // to a single `_`, so it is neither a command boundary nor a word boundary
      // (`sed\\;` is one word, not the command `sed`).
      escapedChars.add(out.length);
      out += /[\w./=-]/.test(text[i + 1]) ? text[i + 1] : '_';
      i += 2; escapedAt = out.length;
    }
    else if (c === "'") {
      const close = text.indexOf("'", i + 1);
      if (close < 0) { out += text.slice(i); i = n; break; }
      out += quoted(text.slice(i + 1, close));
      i = close + 1;
      escapedAt = out.length; // even an empty quote starts a word
    } else if (c === '"') {
      // `\0` stands for an expansion: not a word character, so it ends an option prefix.
      let content = '';
      i++;
      while (i < n && text[i] !== '"') {
        if (text[i] === '\\' && text[i + 1] === '\n') i += 2;
        else if (text[i] === '\\' && i + 1 < n) {
          content += '$`"\\'.includes(text[i + 1]) ? text[i + 1] : text.slice(i, i + 2);
          i += 2;
        } else if (text[i] === '$' && text[i + 1] === '(') { substitution(); content += '\0'; }
        else if (text[i] === '`') { backtick(); content += '\0'; }
        else { content += text[i]; i++; }
      }
      if (i < n) i++;
      out += quoted(content);
      escapedAt = out.length;
    } else if (c === '$' && text[i + 1] === '(') { substitution(); out += EXPANSION; }
    else if (c === '`') { backtick(); out += EXPANSION; }
    else if (c === '#' && atWordStart()) {
      const nl = text.indexOf('\n', i);
      const end = nl < 0 ? n : nl;
      out += ' '.repeat(end - i);
      i = end;
    } else if (text.startsWith('<<<', i)) { out += '<<<'; i += 3; }
    else if (c === '<' && text[i + 1] === '<') {
      const m = HEREDOC.exec(text.slice(i));
      if (m) {
        heredocs.push({ delim: heredocDelimiter(m[2]), tabs: m[1] === '-' });
        out += m[0];
        i += m[0].length;
      } else { out += '<<'; i += 2; }
    } else if (c === '\n' && heredocs.length) {
      out += '\n'; i++;
      while (heredocs.length && i < n) {
        const nl = text.indexOf('\n', i);
        const end = nl < 0 ? n : nl;
        const line = text.slice(i, end);
        // Exact match; `<<-` strips leading tabs only.
        if ((heredocs[0].tabs ? line.replace(/^\t+/, '') : line) === heredocs[0].delim) heredocs.shift();
        const r = lexShell(line);
        segs.push(...r.segs);
        out += r.out + (nl < 0 ? '' : '\n');
        i = nl < 0 ? n : nl + 1;
      }
    } else if (/[a-z]/.test(c) && atWordStart() && CASE_WORD.test(text.slice(i, i + 5))) {
      const w = CASE_WORD.exec(text.slice(i, i + 5))[1];
      const top = cases.length - 1;
      if (w === 'case' && cases[top] !== 'pattern' && cases[top] !== 'word' && atCommandStart()) cases.push('word');
      else if (w === 'in' && cases[top] === 'word') cases[top] = 'pattern';
      else if (w === 'esac' && (cases[top] === 'pattern' || (cases[top] === 'body' && atCommandStart()))) cases.pop();
      out += w; i += w.length;
    } else if (cases.at(-1) === 'pattern' && (c === ')' || c === '(')) {
      if (c === ')') cases[cases.length - 1] = 'body';
      out += c; i++;
    } else if (cases.at(-1) === 'body' && text.startsWith(';;', i) || cases.at(-1) === 'body' && text.startsWith(';&', i)) {
      const t = text.startsWith(';;&', i) ? 3 : 2;
      cases[cases.length - 1] = 'pattern';
      out += text.slice(i, i + t); i += t;
    } else if (inSubst && c === '(') { depth++; out += c; i++; }
    else if (inSubst && c === ')') {
      i++;
      if (depth === 0) break;
      depth--; out += c;
    } else { out += c; i++; }
  }
  return { out, segs, end: i };
}
export function maskQuoted(text) {
  return lexShell(text).out;
}
export function gnuOnlyViolations(text) {
  const { out, segs } = lexShell(text);
  return [out, ...segs].flatMap((s) => joinContinuations(s).split('\n'))
    .flatMap((l) => GNU_ONLY.filter(([re]) => re.test(l)).map(([, what]) => `${what}: ${l.trim()}`));
}

test('publish-release-assets.sh uses no GNU-only constructs (#2403)', () => {
  const script = join(dirname(fileURLToPath(import.meta.url)), 'publish-release-assets.sh');
  assert.deepEqual(gnuOnlyViolations(readFileSync(script, 'utf8')), []);
});

test('gnuOnlyViolations flags each banned construct and ignores comments', () => {
  for (const l of ['sed -e s/a/b/ f', 'date -u +%s', 'grep -nF x f', 'stat x; echo -d', 'find . -name x | grep -c y',
    "echo 'x | sed -i y'", "grep -e 'a|b' f | sed -n p"]) {
    assert.deepEqual(gnuOnlyViolations(l), [], l);
  }
  for (const l of ["find . -printf '%f'", 'sed -i s/a/b/ f', 'readlink -f x', 'stat -c %s f', 'date -d now', 'grep -P x f',
    // combined flags, attached arguments, preceding options, long forms
    'grep -Pn pattern file', "sed -i'' 's/a/b/' file", 'sed -i.bak s/a/b/ f', 'sed -n -i s/a/b/ f', 'date -u -d now',
    'readlink -e -f x', 'stat -L -c %s f', 'date --date=now', 'grep --perl-regexp x f', 'find . -type f -printf x',
    // backslash continuations
    "find . \\\n  -printf '%f'", 'grep -n \\\n  -P x f',
    // separators inside quoted arguments are not command boundaries
    "sed -e 's|a|b|' -i file", "grep -e 'a|b' -P file", 'sed -e "s;a;b;" -i f', "grep -e 'a&b' -P f",
    // command substitutions inside double quotes execute and must be inspected
    'local_files="$(find . -mindepth 1 -printf \'%f\\n\')"', 'x="a $(sed -i s/a/b/ f) b"', 'x="`readlink -f y`"',
    "x=\"`sed -e 's|a|b|' -i f`\"",
    // a ` #` inside a quoted argument is not a comment
    "grep -e ' #.*' -P file", "sed -e 's/a/ #/' -i file", 'grep -e " #" \\\n  -P f']) {
    assert.equal(gnuOnlyViolations(l).length, 1, l);
  }
  assert.deepEqual(gnuOnlyViolations("# find -printf is banned\nfind . -mindepth 1 -maxdepth 1"), []);
});

test('gnuOnlyViolations tokenises shell words across quotes and lines (#2658)', () => {
  for (const l of [
    // a banned option passed as a quoted argument is still that option
    "grep '-P' x f", 'sed "-i" s/a/b/ f', "date '--date=now'", "grep -n'P' x f",
    // a quoted long option whose value has spaces keeps its option prefix (both quote styles)
    "date '--date=1 day ago'", 'date "--date=1 day ago"',
    // a literal newline inside a quoted argument is not a command boundary
    "grep -e 'a\nb' -P file", 'grep -e "a\nb" -P file',
    // quotes or `)` in a comment inside $(...) do not hide the code after it
    "x=\"$(\n # don't hide code\n sed -i s/a/b/ f\n)\"", "x=\"$(\n # (a) or b)\n sed -i s/a/b/ f\n)\"",
    // after a backslash-newline continuation
    "sed -e 's/a/b/' \\\n  -i f", 'x="$(date \\\n  -d now)"',
    // in a multiline $(...) substitution, bare and inside double quotes
    "x=$(\n  find . \\\n    -printf '%f'\n)", 'x="$(\n  find . |\n  grep -n \\\n   -P y\n)"',
    // after a multiline quoted string has closed
    "echo 'a\nb'; sed -i s/a/b/ f",
    // a here-document body may be fed to a shell: it is inspected as code
    "sh <<'EOF'\nreadlink -f x\nEOF",
    // a `)` in a here-document body inside $(...) does not close the substitution
    "x=\"$(cat <<'EOF'\n)\nEOF\nsed -i s/a/b/ f\n)\"",
    // a `#` inside a continued word is not a comment
    "echo foo\\\n#bar; sed -i s/a/b/ f",
    // heredoc terminators must match exactly (leading space is not stripped)
    "x=\"$(cat <<'EOF'\n EOF\n)\nEOF\nsed -i s/a/b/ f\n)\"",
    // an unparenthesized case arm's `)` does not close the substitution
    "x=\"$(case foo in\n foo) sed -i s/a/b/ f;;\nesac)\"",
    "x=\"$(case foo in\n (foo) echo;;\n bar) sed -i s/a/b/ f;;\nesac)\"",
    // an escaped double quote does not close the string
    'x="$(printf \'%s\' "\\"")"\nsed -i s/a/b/ f',
    // a quoted option keeps its prefix around a substitution
    'sed "-i$(printf .bak)" s/a/b/ f',
    // backslash-newline inside an option word, unquoted and double-quoted
    'grep "-\\\nP" x f', "grep -\\\n'P' x f",
    // a multiline substitution is one word of its enclosing command
    'grep "$(\n printf foo\n)" -P file',
    // empty quotes start a word, so a following `#` is not a comment
    "printf '%s\\n' ''#marker; sed -i s/a/b/ f", "printf '%s\\n' \"\"#marker; sed -i s/a/b/ f",
    // reserved words as arguments or patterns do not open or close a case
    'x="$(echo case in)"\nsed -i s/a/b/ f', "x=\"$(echo esac)\"\nsed -i s/a/b/ f",
    "x=\"$(case foo in\n case) echo;;\n bar) sed -i s/a/b/ f;;\nesac)\"",
    // escaped separators are literal, so the command after a real one is still found
    "echo a \\| x; sed -i s/a/b/ f", "x=\"$(\\if case in)\"\nsed -i s/a/b/ f", "/usr/bin\\/sed -i s/a/b/ f", "/usr/bin/\\sed -i s/a/b/ f", "echo a\\;b; grep -P x f", "sed \\-i s/a/b/ f",
    "sed --in-place\\=.bak s/a/b/ f", "stat --format\\=%s f", "date --date\\=now",
    // quoted and `<<-` here-document delimiters: bodies are code and end at the delimiter
    "sh <<-'EOF'\n\tsed -i s/a/b/ f\n\tEOF", "sh <<\"EOF\"\nreadlink -f x\nEOF",
    "cat <<\\EOF\nhi\nEOF\nsed -i s/a/b/ f", "cat <<-EOF\n\thi\n\tEOF\nsed -i s/a/b/ f",
    // nested quotes inside $(...)
    "x=\"$(printf '%s' \"$(sed -i s/a/b/ f)\")\"", "x=\"$(echo \"a 'b\" ; sed -i s/a/b/ f)\"",
    "x=$(echo \"it's\"); sed -i s/a/b/ f"]) {
    assert.equal(gnuOnlyViolations(l).length, 1, l);
  }
  for (const l of [
    // a banned option only inside a string literal is not run
    "echo 'do not use sed -i here'", 'echo "date -d is GNU-only"', "fail 'grep -P\n  is not portable'",
    'x="a\nsed -i b"', "msg=\"$(printf '%s' 'stat -c')\"",
    // an apostrophe in a comment does not open a quote that hides later code
    "# don't\nfind . -name x",
    // quoted words that are only printed are not commands
    "printf '%s\\n' 'grep' '-P'", 'printf "%s" "sed" "-i"',
    // a here-string is not a here-document: what follows is still lexed as code
    "cat <<<word\nmsg='do not use\nsed -i\nhere'",
    // a hyphenated here-document delimiter is the whole word, so the body ends
    "cat <<END-OF-TEXT\nhi\nEND-OF-TEXT\nmsg='do not use\nsed -i\nhere'",
    // a delimiter of concatenated fragments is the whole dequoted word
    "cat <<E'OF'\nhi\nEOF\nmsg='do not use\nsed -i\nhere'", "cat <<-\"E\"OF\nhi\n\tEOF\nmsg='do not use\nsed -i\nhere'",
    // a case statement's own words are not findings
    "case x in a) echo;; esac\necho \"$(case y in (b) echo ok;; esac)\"",
    // an escaped separator is not a command boundary
    "echo a\\;sed -i", "echo sed\\; -i", "echo grep\\| -P x", "echo date\\& -d now", "echo a\\|grep -P x", "echo a\\&date -d now",
    // quoted, escaped and `<<-` delimiters end their bodies
    "cat <<-'EOF'\n\thi\n\tEOF\nmsg='do not use\nsed -i\nhere'", "cat <<\\EOF\nhi\nEOF\nmsg='do not use\nsed -i\nhere'",
    // nested quotes inside $(...) still mask literal text
    "x=\"$(printf '%s' \"sed -i\")\"", "x=\"$(echo \"a 'sed -i' b\")\""]) {
    assert.deepEqual(gnuOnlyViolations(l), [], l);
  }
  assert.equal(gnuOnlyViolations("# don't\nsed -i x f").length, 1);
});

// Behavioural: run publish-release-assets.sh against a fake `gh` backed by a
// directory. `release/.draft` marks a draft; `release/.state.<name>` overrides
// an asset's upload state; `release/.nodigest` hides digests (older GitHub);
// `release/.corrupt` makes every upload "succeed" while storing other bytes.
function runPublish(setup) {
  const root = mkdtempSync(join(tmpdir(), 'pra-'));
  const rel = join(root, 'release'), dist = join(root, 'dist'), bin = join(root, 'bin');
  mkdirSync(dist); mkdirSync(bin);
  writeFileSync(join(bin, 'gh'), `#!/usr/bin/env bash
rel=${JSON.stringify(rel)}
case "$1 $2" in
  "release view")
    [ -d "$rel" ] || exit 1
    [[ " $* " == *" --json "* ]] || exit 0
    d=false; [ -f "$rel/.draft" ] && d=true
    printf '{"isDraft":%s,"assets":[' "$d"; sep=""
    for f in "$rel"/*; do
      [ -e "$f" ] || continue; n="$(basename "$f")"; st=uploaded
      [ -f "$rel/.state.$n" ] && st="$(cat "$rel/.state.$n")"
      dg="sha256:$(sha256sum "$f" | cut -d' ' -f1)"; [ -f "$rel/.nodigest" ] && dg=""
      printf '%s{"name":"%s","state":"%s","digest":"%s"}' "$sep" "$n" "$st" "$dg"; sep=,
    done
    printf ']}\\n';;
  "release create") mkdir -p "$rel"; [[ " $* " == *" --draft "* ]] && touch "$rel/.draft"; echo "$*" > "$rel/.create";;
  "release upload") cp "$4" "$rel/"; [ -f "$rel/.corrupt" ] && echo corrupt >> "$rel/$(basename "$4")"; :;;
  "release edit") [[ " $* " == *" --draft=false "* ]] && rm -f "$rel/.draft"; echo "$*" > "$rel/.edit";;
  "release download")
    d="" p=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; [ "$1" = --pattern ] && p="$2"; shift; done
    mkdir -p "$d"; cp "$rel/$p" "$d/";;
  *) exit 2;;
esac
`, { mode: 0o755 });
  writeFileSync(join(dist, 'a.bin'), 'build-2');
  writeFileSync(join(dist, 'b.bin'), 'b');
  execFileSync('bash', ['-c', 'sha256sum a.bin b.bin > SHA256SUMS'], { cwd: dist });
  setup(rel, dist);
  const script = join(dirname(fileURLToPath(import.meta.url)), 'publish-release-assets.sh');
  const r = spawnSync('bash', [script, 'o/r', 'v1', dist, 't', 'n'], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` }, encoding: 'utf8' });
  const files = existsSync(rel) ? readdirSync(rel).filter((f) => !f.startsWith('.')).sort() : [];
  const draft = existsSync(join(rel, '.draft'));
  const created = existsSync(join(rel, '.create')) ? readFileSync(join(rel, '.create'), 'utf8') : '';
  const edited = existsSync(join(rel, '.edit')) ? readFileSync(join(rel, '.edit'), 'utf8') : '';
  rmSync(root, { recursive: true, force: true });
  return { status: r.status, files, draft, created, edited, stderr: r.stderr };
}

/** Seed the fake release with `files` ({name: content}) plus a SHA256SUMS over `sums` names. */
function seed(rel, files, sums = []) {
  mkdirSync(rel, { recursive: true });
  for (const [n, c] of Object.entries(files)) writeFileSync(join(rel, n), c);
  if (sums.length) execFileSync('bash', ['-c', `sha256sum ${sums.join(' ')} > SHA256SUMS`], { cwd: rel });
}

test('publish-release-assets: fresh release is created as a draft, filled, then published', () => {
  const r = runPublish(() => {});
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin', 'b.bin']);
  assert.match(r.created, /--draft/);
  assert.equal(r.draft, false);
});

test('publish-release-assets: an identical re-run is idempotent and publishes a leftover draft', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
    writeFileSync(join(rel, '.draft'), '');
  });
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin', 'b.bin']);
  assert.equal(r.draft, false);
  // The leftover draft's body is replaced with this run's notes as it publishes.
  assert.match(r.edited, /--notes n /);
  assert.match(r.edited, /--draft=false/);
});

test('publish-release-assets: identical re-run verifies by download when GitHub reports no digest', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2', '.nodigest': '', '.draft': '' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.equal(r.status, 0, r.stderr);
});

test('publish-release-assets: partial earlier upload without SHA256SUMS fails closed', () => {
  const r = runPublish((rel) => seed(rel, { 'a.bin': 'build-1' }));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /not covered by its published SHA256SUMS/);
  assert.deepEqual(r.files, ['a.bin']);
});

test('publish-release-assets: a different published SHA256SUMS fails closed before any upload', () => {
  // Manifest-first interrupted run of ANOTHER build: only SHA256SUMS made it up.
  const r = runPublish((rel) => {
    seed(rel, { 'a.bin': 'build-1', 'b.bin': 'b' }, ['a.bin', 'b.bin']);
    rmSync(join(rel, 'a.bin')); rmSync(join(rel, 'b.bin'));
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /SHA256SUMS that differs/);
  assert.deepEqual(r.files, ['SHA256SUMS']);
});

test('publish-release-assets: an asset whose bytes do not match the manifest fails closed', () => {
  // Same manifest as ours, but the uploaded a.bin is other content (e.g. truncated).
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': '' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /refusing to replace/);
});

test('publish-release-assets: a not-fully-uploaded asset fails closed', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2', '.state.a.bin': 'starter' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /not fully uploaded/);
});

test('publish-release-assets: a remote SHA256SUMS differing only in trailing text fails closed', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { '.draft': '' });
    writeFileSync(join(rel, 'SHA256SUMS'), readFileSync(join(dist, 'SHA256SUMS'), 'utf8').replace(/a\.bin\n/, 'a.bin junk\n'));
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /SHA256SUMS that differs/);
});

test('publish-release-assets: a local file outside SHA256SUMS fails before any release change', () => {
  const r = runPublish((rel, dist) => writeFileSync(join(dist, 'stray.txt'), 'x'));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /exactly SHA256SUMS and the files it lists/);
  assert.deepEqual(r.files, []);
  assert.equal(r.created, '', 'no draft may be created when local validation fails');
});

test('publish-release-assets: an upload that stores different bytes is never published', () => {
  const r = runPublish((rel) => seed(rel, { '.draft': '', '.corrupt': '' }));
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /differs|refusing to replace/);
  assert.equal(r.draft, true);
});

test('publish-release-assets: an extra asset already on the release fails closed', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'stray.bin': 'x', '.draft': '' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /not listed in this build's SHA256SUMS: stray\.bin/);
  assert.equal(r.draft, true);
});

test('publish-release-assets: an incomplete PUBLIC release is never uploaded to', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.notEqual(r.status, 0);
  assert.match(r.stderr, /already public but lacks: b\.bin/);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin']);
});

test('publish-release-assets: a complete PUBLIC release is a no-op', () => {
  const r = runPublish((rel, dist) => {
    seed(rel, { 'a.bin': 'build-2', 'b.bin': 'b' });
    execFileSync('cp', [join(dist, 'SHA256SUMS'), rel]);
  });
  assert.equal(r.status, 0, r.stderr);
  assert.deepEqual(r.files, ['SHA256SUMS', 'a.bin', 'b.bin']);
});

test('binaryViolations: a conditional or non-blocking SHA256SUMS writer is flagged', () => {
  const sums = '      - run: (cd dist && sha256sum -- * > SHA256SUMS)\n';
  for (const extra of ["        if: ${{ env.SUMS == 'yes' }}\n", '        continue-on-error: true\n']) {
    const bad = GOOD.replace(sums, sums + extra);
    assert.match(binaryViolations(bad).join('\n'), /SHA256SUMS writer must not be conditional/, extra);
  }
});

test('binaryViolations: a build job feeding the publisher must download with digest-mismatch: error', () => {
  const build = (ref, extra = '') => GOOD.replace('jobs:\n', `jobs:\n  build:\n    steps:\n      - uses: actions/download-artifact@${ref}\n        with:\n          name: prebuilt-sources\n${extra}`);
  assert.deepEqual(binaryViolations(build('v8', '          digest-mismatch: error\n')), []);
  assert.match(binaryViolations(build('v7')).join('\n'), /build: downloads artifacts .* does not fail on a digest mismatch/);
  assert.match(binaryViolations(build('v8', '          digest-mismatch: warn\n')).join('\n'), /build: download-artifact must keep `digest-mismatch: error`/);
  for (const key of ['continue-on-error: true', 'if: always()'])
    assert.match(binaryViolations(build('v8', `        ${key}\n`)).join('\n'), /build: the artifact download must not be conditional .* or tolerate failure/, key);
});

test('binaryViolations: every downloadable copy is verified before it is published or selected', () => {
  const pre = '      - run: scripts/verify-release-dir.sh dist .github/workflows/w.yml\n';
  const post = '      - run: scripts/verify-published-release.sh "$PLUGIN_REPO" v1 "$RUNNER_TEMP/published" .github/workflows/w.yml dist/SHA256SUMS\n';
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x\n';
  const G = `${GOOD}\n`;
  const why = (t) => { assert.notEqual(t, G, 'mutation did not apply'); return binaryViolations(t).join('\n'); };
  assert.deepEqual(binaryViolations(G), []);
  assert.match(why(G.replace(pre, '')), /verify-release-dir\.sh after attestation/);
  assert.match(why(G.replace(post, '')), /verify-published-release\.sh after the release is published/);
  // Post-publish verification after the mirror is too late.
  assert.match(why(G.replace(post, '').replace(mirror, mirror + post)), /verify-published-release\.sh after/);
  // Marker bump is a pointer too.
  assert.match(why(G.replace(post, '').replace(mirror, '      - run: jq . nanobpmn-binary.json\n')), /verify-published-release\.sh after/);
  for (const extra of ['        if: always()\n', '        continue-on-error: true\n']) {
    assert.match(why(G.replace(pre, pre + extra)), /verification steps must not be conditional/);
    assert.match(why(G.replace(post, post + extra)), /verification steps must not be conditional/);
  }
  assert.match(why(G.replace(mirror, '      - run: aws s3 cp dist/x s3://b/x\n')), /never the local `dist`/);
  assert.match(why(G.replace(post, post.replace(' dist/SHA256SUMS', ''))), /pass the locally verified SHA256SUMS/);
  // A second GitHub release write after verification: verification no longer sees the final set.
  assert.match(why(G.replace(post, post + '      - run: gh release upload v1 extra.bin\n')), /verify-published-release\.sh after the release is published/);
});

test('binaryViolations: a marker bump overriding the success() gate is flagged', () => {
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  const marker = `${mirror}\n      - run: jq . nanobpmn-binary.json`;
  assert.deepEqual(binaryViolations(GOOD.replace(mirror, marker)), []);
  for (const cond of ['always()', '${{ failure() }}', '${{ !cancelled() }}', 'success() || always()'])
    assert.match(binaryViolations(GOOD.replace(mirror, `${marker}\n        if: ${cond}`)).join('\n'), /pointer step .* may only use `success\(\)`/, cond);
});

/** Run verify-published-release.sh against a fake gh; `rel` = {name: content}, `opts` = {draft, unattested}. */
function runVerifyPublished(rel, { draft = false, unattested = [], sums, expected } = {}) {
  const root = mkdtempSync(join(tmpdir(), 'vpr-'));
  const relDir = join(root, 'rel'), bin = join(root, 'bin');
  mkdirSync(relDir); mkdirSync(bin);
  for (const [n, c] of Object.entries(rel)) writeFileSync(join(relDir, n), c);
  const listed = sums ?? Object.keys(rel);
  execFileSync('bash', ['-c', `sha256sum ${listed.join(' ')} > SHA256SUMS`], { cwd: relDir });
  const exp = join(root, 'expected-SHA256SUMS');
  if (expected) {
    const ed = join(root, 'built'); mkdirSync(ed);
    for (const [n, c] of Object.entries(expected)) writeFileSync(join(ed, n), c);
    execFileSync('bash', ['-c', `sha256sum ${Object.keys(expected).join(' ')} > ${JSON.stringify(exp)}`], { cwd: ed });
  }
  else writeFileSync(exp, readFileSync(join(relDir, 'SHA256SUMS')));
  writeFileSync(join(bin, 'gh'), `#!/usr/bin/env bash
case "$1 $2" in
  "release view") echo ${draft};;
  "release download") d=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; shift; done; mkdir -p "$d"; cp ${JSON.stringify(relDir)}/* "$d/";;
  "attestation verify") [ "$GH_TOKEN" = attest ] || exit 3
    [ "$4 $5 $6 $7 $8 $9" = "--repo o/r --source-ref refs/tags/v1 --signer-workflow o/r/.github/workflows/w.yml" ] || { echo "fake gh: unexpected attestation args: $*" >&2; exit 4; }
    case " ${unattested.join(' ')} " in *" $(basename "$3") "*) exit 1;; esac;;
  *) exit 2;;
esac
`, { mode: 0o755 });
  const script = join(dirname(fileURLToPath(import.meta.url)), 'verify-published-release.sh');
  const r = spawnSync('bash', [script, 'o/r', 'v1', join(root, 'out'), '.github/workflows/w.yml', exp], {
    env: { ...process.env, PATH: `${bin}:${process.env.PATH}`, RELEASE_GH_TOKEN: 'rel', ATTEST_GH_TOKEN: 'attest', GITHUB_REPOSITORY: 'o/r', GITHUB_REF_NAME: 'v1' },
    encoding: 'utf8',
  });
  rmSync(root, { recursive: true, force: true });
  return r;
}

test('verify-published-release: a complete, checksummed, attested public release passes', () => {
  const r = runVerifyPublished({ 'a.bin': 'a', 'b.bin': 'b' });
  assert.equal(r.status, 0, r.stderr);
});

test('verify-published-release: fails closed on a draft, a missing attestation, or an unlisted asset', () => {
  assert.match(runVerifyPublished({ 'a.bin': 'a' }, { draft: true }).stderr, /is a draft/);
  assert.match(runVerifyPublished({ 'a.bin': 'a', 'b.bin': 'b' }, { unattested: ['b.bin'] }).stderr, /b\.bin has no build-provenance/);
  assert.match(runVerifyPublished({ 'a.bin': 'a', 'b.bin': 'b' }, { sums: ['a.bin'] }).stderr, /exactly SHA256SUMS and the files it lists/);
});

test('verify-published-release: a valid subset (asset + manifest line removed) fails against the build set', () => {
  const built = { 'a.bin': 'a', 'b.bin': 'b' };
  assert.equal(runVerifyPublished(built, { expected: built }).status, 0);
  // Release lost b.bin and its line, but the build matrix produced both.
  assert.match(runVerifyPublished({ 'a.bin': 'a' }, { expected: built }).stderr, /differs from the verified build set/);
  // Same names, replaced content (consistent manifest) also fails.
  assert.match(runVerifyPublished({ 'a.bin': 'a', 'b.bin': 'X' }, { expected: built }).stderr, /differs from the verified build set|SHA256SUMS/);
});

test('binaryViolations: a publish job running past a failed, skipped or tolerated needed job is flagged (#2462)', () => {
  const wf = (pubHead, buildHead = '') => GOOD.replace('jobs:\n', `jobs:\n  build:\n${buildHead}    steps:\n      - run: make\n`)
    .replace('  publish:\n', `  publish:\n    needs: [build]\n${pubHead}`);
  assert.deepEqual(binaryViolations(wf('')), []);
  assert.deepEqual(binaryViolations(wf("    if: github.ref_type == 'tag'\n")), []);
  assert.deepEqual(binaryViolations(wf("    if: needs.build.result == 'success'\n")), []);
  for (const cond of ['always()', '${{ !cancelled() }}', "needs.build.result != 'failure'", "${{ always() && needs.build.result == 'skipped' }}", 'failure()'])
    assert.match(binaryViolations(wf(`    if: ${cond}\n`)).join('\n'), /publish: (a publishing job may only use|requires needs\.build\.result)/, cond);
  assert.match(binaryViolations(wf('    continue-on-error: true\n')).join('\n'), /publish: a publishing job must not set `continue-on-error:`/);
  assert.match(binaryViolations(wf('', '    continue-on-error: true\n')).join('\n'), /needed job build must not set `continue-on-error:`/);
  // Transitive: a signing job the build depends on.
  const chain = wf('', '    needs: sign\n').replace('jobs:\n', 'jobs:\n  sign:\n    continue-on-error: true\n    steps:\n      - run: sign\n');
  assert.match(binaryViolations(chain).join('\n'), /needed job sign must not set/);
  // jobNeeds reads the decoded value: a string or a list of job names; anything else fails closed.
  assert.deepEqual(jobNeeds(['a', 'b']), ['a', 'b']);
  assert.deepEqual(jobNeeds('a'), ['a']);
  assert.deepEqual(jobNeeds(undefined), []);
  for (const bad of ['${{ x }}', { a: 1 }, [1], ['a', ['b']]]) assert.equal(jobNeeds(bad), null, JSON.stringify(bad));
  assert.match(binaryViolations(wf('').replace('needs: [build]', 'needs: { build: 1 }')).join('\n'), /cannot parse/);
  for (const spelled of ['["build"]', "'build'", '\n      - "build"', '\n    - build', '[\n      "build"\n    ]'])
    assert.match(binaryViolations(wf('', '    continue-on-error: true\n').replace('needs: [build]', `needs: ${spelled}`)).join('\n'),
      /needed job build must not set/, spelled);
  assert.match(binaryViolations(wf('').replace('needs: [build]', 'needs: [ghost]')).join('\n'), /needs unknown job ghost/);
  // Quoted or spaced YAML keys are the same key: no key-formatting bypass of the gate.
  for (const k of ['if :', "'if':", '"if":', 'if\t:'])
    assert.match(binaryViolations(wf(`    ${k} always()\n`)).join('\n'), /a publishing job may only use/, k);
  for (const k of ['continue-on-error :', "'continue-on-error':", '"continue-on-error":']) {
    assert.match(binaryViolations(wf(`    ${k} true\n`)).join('\n'), /publish: a publishing job must not set/, k);
    assert.match(binaryViolations(wf('', `    ${k} true\n`)).join('\n'), /needed job build must not set/, k);
  }
  for (const k of ['needs :', "'needs':", '"needs":'])
    assert.match(binaryViolations(wf('', '    continue-on-error: true\n').replace('needs:', k)).join('\n'), /needed job build must not set/, k);
  // Step-level keys likewise.
  for (const k of ['if :', "'if':", '"if":'])
    assert.match(binaryViolations(GOOD.replace('      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x', `$&\n        ${k} always()`)).join('\n'),
      /may only use `success\(\)`/, k);
  // A blank line inside a block-scalar `if:` must not truncate the condition.
  assert.match(binaryViolations(wf("    if: >-\n      github.ref_type == 'tag'\n\n      || always()\n")).join('\n'),
    /a publishing job may only use/);
});

test('publish-release-assets: a malformed SHA256SUMS line fails before any release change (#2462)', () => {
  for (const bad of [(s) => s.replace(/a\.bin\n/, 'a.bin junk\n'), (s) => `${s}# comment\n`, (s) => s.replace(/^([0-9a-f]{64}) /m, '$1\t')]) {
    const r = runPublish((rel, dist) => writeFileSync(join(dist, 'SHA256SUMS'), bad(readFileSync(join(dist, 'SHA256SUMS'), 'utf8'))));
    assert.notEqual(r.status, 0);
    assert.equal(r.created, '', 'no draft may be created when the manifest is malformed');
    assert.deepEqual(r.files, []);
  }
});

test('binaryViolations: a commented-out safeguard in run: does not count (#2462)', () => {
  const verify = GOOD.replace('      - run: scripts/verify-release-dir.sh dist .github/workflows/w.yml',
    '      - run: |\n          # scripts/verify-release-dir.sh dist .github/workflows/w.yml\n          true');
  assert.notEqual(verify, GOOD);
  assert.match(binaryViolations(verify).join('\n'), /verify-release-dir/);
  const sums = GOOD.replace('      - run: (cd dist && sha256sum -- * > SHA256SUMS)',
    '      - run: |\n          # (cd dist && sha256sum -- * > SHA256SUMS)\n          true');
  assert.notEqual(sums, GOOD);
  assert.notDeepEqual(binaryViolations(sums), []);
});

test('binaryViolations: a trailing continuation cannot swallow the next step (#2462)', () => {
  const bad = ['jobs:', '  up:', '    steps:', '      - run: |', '          true \\',
    '      - run: aws s3 cp dist/a s3://b/a', '        if: always()'].join('\n');
  const steps = parseWorkflow(bad).doc.jobs.up.steps;
  assert.equal(steps.length, 2);
  assert.match(binaryViolations(bad).join('\n'), /publishing step may only use `success\(\)`/);
});

// Follow-up hardening from the #2399 review (#2460).
test('binaryViolations: a verifier piped to a logger is flagged (#2460)', () => {
  const pre = '      - run: scripts/verify-release-dir.sh dist .github/workflows/w.yml';
  const post = '      - run: scripts/verify-published-release.sh "$PLUGIN_REPO" v1 "$RUNNER_TEMP/published" .github/workflows/w.yml dist/SHA256SUMS';
  for (const v of [pre, post]) {
    const piped = GOOD.replace(v, `${v} | tee verify.log`);
    assert.notEqual(piped, GOOD);
    assert.match(binaryViolations(piped).join('\n'), /must not be piped/);
    const block = GOOD.replace(v, `      - run: |\n          ${v.slice(13)} 2>&1 \\\n            | logger -t release`);
    assert.match(binaryViolations(block).join('\n'), /must not be piped/);
  }
  // A verifier inside a multiline shell group piped as a whole (#3543 review).
  for (const g of ['{\n  scripts/verify-release-dir.sh dist w.yml\n} | tee verify.log',
    '(\n  scripts/verify-release-dir.sh dist w.yml\n) | tee verify.log',
    '{ echo start\n  scripts/verify-release-dir.sh dist w.yml; } 2>&1 | logger'])
    assert.match(verifierPipeViolations(g).join('\n'), /must not be piped/, g);
  // `||` is not a pipe; it is still flagged as failure-tolerant only by other rules.
  assert.deepEqual(verifierPipeViolations('scripts/verify-release-dir.sh dist w.yml > log'), []);
});

test('binaryViolations: the S3 mirror source is bound to the verifier output dir (#2460)', () => {
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  const why = (t) => { assert.notEqual(t, GOOD, 'mutation did not apply'); return binaryViolations(t).join('\n'); };
  // Some other directory than the verified one, not just `dist`.
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/unverified/x" s3://b/x')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3 sync build/ s3://b/p/')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3api put-object --bucket b --key k --body other/x')), /verified output dir/);
  // A loop over the verified dir, and a file generated in the same step, are bound.
  assert.deepEqual(binaryViolations(GOOD.replace(mirror,
    '      - run: |\n          for f in "$RUNNER_TEMP"/published/*; do aws s3 cp "$f" s3://b/latest/x; done')), []);
  assert.deepEqual(binaryViolations(GOOD.replace(mirror,
    '      - run: |\n          for f in "$RUNNER_TEMP"/published/*; do aws s3 cp "$f" s3://b/latest/x; done\n          cat > version.json <<JSON\n          {}\n          JSON\n          aws s3 cp version.json s3://b/latest/version.json')), []);
  // A loop over some other dir is not, nor one that adds another dir to the verified one.
  assert.match(why(GOOD.replace(mirror,
    '      - run: |\n          for f in "$RUNNER_TEMP"/published/* other/*; do aws s3 cp "$f" s3://b/latest/x; done')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror,
    '      - run: |\n          for f in other/*; do aws s3 cp "$f" s3://b/latest/x; done')), /verified output dir/);
  // Two loops reusing one variable: each upload is bound by every loop over it (#3543 review).
  assert.match(why(GOOD.replace(mirror,
    '      - run: |\n          for f in "$RUNNER_TEMP"/published/*; do aws s3 cp "$f" s3://b/latest/x; done\n          for f in other/*; do aws s3 cp "$f" s3://b/latest/y; done')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror,
    '      - run: |\n          for f in other/*; do aws s3 cp "$f" s3://b/latest/y; done\n          for f in "$RUNNER_TEMP"/published/*; do aws s3 cp "$f" s3://b/latest/x; done')), /verified output dir/);
  // Parent-directory traversal out of the verified dir, direct and in a loop (#3543 review).
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/published/../unverified/x" s3://b/latest/x')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3api put-object --if-none-match \'*\' --bucket b --key latest/x --body "$RUNNER_TEMP/published/../x"')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror,
    '      - run: |\n          for f in "$RUNNER_TEMP"/published/../*; do aws s3 cp "$f" s3://b/latest/x; done')), /verified output dir/);
  // Adjacent quoted/unquoted fragments are one shell word (#3543 review).
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/published"/../unverified/x s3://b/latest/x')), /verified output dir/);
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3api put-object --if-none-match \'*\' --bucket b --key latest/x --body "$RUNNER_TEMP/published"/../unverified/x')), /verified output dir/);
  assert.deepEqual(binaryViolations(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP"/published/x s3://b/latest/x')), []);
  // The verifier's dir argument spelled with adjacent fragments is read whole, not as `$RUNNER_TEMP`.
  const split = GOOD.replace('"$RUNNER_TEMP/published" .github', '"$RUNNER_TEMP"/published .github');
  assert.notEqual(split, GOOD);
  assert.deepEqual(binaryViolations(split), []);
  assert.match(binaryViolations(split.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/other/x" s3://b/latest/x')).join('\n'), /verified output dir/);
  assert.deepEqual(shellWords('a "$D"/x \'y\'z "p q"'), ['a', '$D/x', 'yz', 'p q']);
  // Captured output still runs the write: parsed, or fail closed (#3543 review).
  for (const c of ['result="$(aws s3api put-object --bucket b --key processos/v1/x --body other/x)"',
    'r=$(aws s3 cp other/x s3://b/latest/x)', 'r=`aws s3 cp other/x s3://b/latest/x`'])
    assert.match(why(GOOD.replace(mirror, `      - run: ${c}`)), /verified output dir/, c);
  assert.match(why(GOOD.replace(mirror, '      - run: result="$(aws s3api put-object --bucket b --key processos/v1/x --body other/x)"')), /create-only/);
  assert.match(s3MirrorViolations('x=1 eval "aws s3 cp a s3://b/c"', '/d').join('\n'), /cannot parse|verified output dir/);
  // Safe first, unsafe second: every command of a list is checked, background `&` included.
  const safe = 'aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  for (const sep of [' & ', ' ; ', ' && ', ' || ', '\n'])
    assert.match(s3MirrorViolations(`${safe}${sep}aws s3 cp other/x s3://b/v1/y; wait`, '$RUNNER_TEMP/published').join('\n'), /verified output dir[\s\S]*create-only/, JSON.stringify(sep));
  assert.match(s3MirrorViolations('if true; then :; else aws s3 cp other/x s3://b/latest/x; fi', '/d').join('\n'), /verified output dir/);
  assert.deepEqual(s3MirrorViolations(`${safe} >/dev/null 2>&1`, '$RUNNER_TEMP/published'), []);
  assert.deepEqual(s3MirrorViolations(`${safe} &>/dev/null`, '$RUNNER_TEMP/published'), []);
});

test('publishesBinaryAssets: an s3api-only publishing job is detected and enforced (#3543 review)', () => {
  const putOnly = '      - run: aws s3api put-object --if-none-match \'*\' --bucket b --key latest/x --body "$RUNNER_TEMP/published/x"';
  assert.equal(publishesBinaryAssets(putOnly), true);
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  const t = GOOD.replace(mirror, putOnly);
  assert.notEqual(t, GOOD);
  assert.deepEqual(binaryViolations(t), []);
  // Enforcement still bites on that job: a non-verified source and a missing create-only condition.
  assert.match(binaryViolations(t.replace('"$RUNNER_TEMP/published/x"', 'dist/x')).join('\n'), /verified output dir/);
  assert.match(binaryViolations(t.replace("--if-none-match '*' ", '').replace('latest/x', 'v1/x')).join('\n'), /create-only/);
  // And the S3/OIDC rule sees s3api: dropping role assumption is flagged.
  const noOidc = t.replace('role-to-assume: ${{ vars.ROLE }}', 'aws-region: x');
  assert.notEqual(noOidc, t);
  assert.match(binaryViolations(noOidc).join('\n'), /OIDC/);
});

test('binaryViolations: versioned S3 objects are create-only; only latest/ is overwritten (#2460)', () => {
  const mirror = '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/latest/x';
  const why = (t) => binaryViolations(t).join('\n');
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/published/x" "s3://b/processos/${GITHUB_REF_NAME}/x"')), /create-only/);
  assert.match(why(GOOD.replace(mirror, '      - run: aws s3api put-object --bucket b --key "processos/v1/x" --body "$RUNNER_TEMP/published/x"')), /create-only/);
  assert.deepEqual(binaryViolations(GOOD.replace(mirror, '      - run: aws s3 cp "$RUNNER_TEMP/published/x" s3://b/processos/latest/x')), []);
  assert.deepEqual(binaryViolations(GOOD.replace(mirror,
    '      - run: aws s3api put-object --if-none-match \'*\' --bucket b --key "processos/v1/x" --body "$RUNNER_TEMP/published/x"')), []);
});

test('staticCredentialViolations: every GitHub-token alias backed by a secret is flagged, ProcessOS shape (#2460)', () => {
  const processos = (k) => GOOD.replace('      - run: scripts/verify-published-release.sh',
    `      - env:\n          ${k}: \${{ secrets.SOME_PAT }}\n        run: scripts/verify-published-release.sh`);
  for (const k of ['RELEASE_GH_TOKEN', 'ATTEST_GH_TOKEN', 'GH_TOKEN', 'GITHUB_TOKEN']) {
    const t = processos(k);
    assert.notEqual(t, GOOD);
    assert.match(binaryViolations(t).join('\n'), /long-lived secret SOME_PAT/, k);
  }
  assert.deepEqual(staticCredentialViolations('RELEASE_GH_TOKEN: ${{ github.token }}'), []);
  assert.deepEqual(staticCredentialViolations('ATTEST_GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}'), []);
});

test('staticCredentialViolations: release scripts get the static AWS key check (#2460)', () => {
  for (const s of ['export AWS_ACCESS_KEY_ID="$KEY"', 'AWS_SECRET_ACCESS_KEY=x aws s3 cp a s3://b/a', 'process.env.AWS_ACCESS_KEY_ID'])
    assert.match(staticCredentialViolations(s).join('\n'), /static AWS access key/, s);
  assert.deepEqual(staticCredentialViolations('aws s3 cp a s3://b/a'), []);
  // Wired into the real scan: no release script uses one today.
  assert.deepEqual(RELEASE_SCRIPTS.flatMap(({ file, text }) => staticCredentialViolations(text).map((w) => `${file}: ${w}`)), []);
});
