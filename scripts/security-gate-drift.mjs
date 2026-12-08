#!/usr/bin/env node
// Upstream drift check for the security-gate fork (#2673).
//
// scripts/security-gate-upstream.json pins the camunda/sdk-infra commit our
// forked files came from. This compares each upstream file at that commit
// with the same file on upstream's branch. When any differ, it opens (or
// updates) ONE tracking issue carrying the diff, so every upstream fix is
// ported or declined deliberately. When none differ, an open tracking issue
// is closed. Run weekly by .github/workflows/security-gate-upstream-drift.yml.
//
// Usage: node scripts/security-gate-drift.mjs   (needs GH_TOKEN, GITHUB_REPOSITORY)
import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
export const PIN_FILE = join(here, 'security-gate-upstream.json');
export const ISSUE_TITLE = 'security-gate fork: camunda/sdk-infra upstream changed';
export const MARKER = '<!-- security-gate-upstream-drift -->';
// GitHub rejects issue bodies over 65536 characters.
export const MAX_BODY = 60000;

export function readPin(path = PIN_FILE) {
  return JSON.parse(readFileSync(path, 'utf8'));
}

/**
 * The tracking-issue body for `changed` ([{ upstream, local, diff }]), or
 * null when nothing changed. `headSha` is upstream's branch head.
 */
export function issueBody(pin, headSha, changed) {
  if (!changed.length) return null;
  const lines = [
    MARKER,
    `Upstream \`${pin.repo}@${pin.branch}\` (\`${headSha.slice(0, 12)}\`) differs from the commit our security-gate fork is pinned to (\`${pin.commit.slice(0, 12)}\`, \`scripts/security-gate-upstream.json\`).`,
    '',
    'For each change below, port it into our fork or decline it, then bump `commit` in `scripts/security-gate-upstream.json` and the provenance headers in the same PR (scripts/security-gate-upstream.test.mjs keeps them in step). Our intentional changes are listed in each file\'s header; see docs/adr/0069-security-gate-fork.md.',
    '',
    `Compare: https://github.com/${pin.repo}/compare/${pin.commit}...${headSha}`,
    '',
  ];
  for (const f of changed) {
    lines.push(`### \`${f.upstream}\` (ours: \`${f.local}\`)`, '', '```diff', f.diff.trimEnd(), '```', '');
  }
  let body = lines.join('\n');
  if (body.length > MAX_BODY) {
    body = `${body.slice(0, MAX_BODY)}\n\`\`\`\n\n…diff truncated; use the compare link above.\n`;
  }
  return body;
}

/** What to do with the tracking issue: { action: 'create'|'update'|'close'|'none', number? }. */
export function plan(openIssue, body) {
  if (body === null) return openIssue ? { action: 'close', number: openIssue.number } : { action: 'none' };
  if (!openIssue) return { action: 'create' };
  return openIssue.body === body ? { action: 'none', number: openIssue.number } : { action: 'update', number: openIssue.number };
}

function run(cmd, args, input) {
  const r = spawnSync(cmd, args, { encoding: 'utf8', input, maxBuffer: 64 * 1024 * 1024 });
  return r;
}

function gh(args, input) {
  const r = run('gh', args, input);
  if (r.status !== 0) throw new Error(`gh ${args.join(' ')} failed: ${r.stderr}`);
  return r.stdout;
}

function fileAt(repo, path, ref) {
  return gh(['api', '-H', 'Accept: application/vnd.github.raw', `repos/${repo}/contents/${path}?ref=${ref}`]);
}

function unifiedDiff(a, b, label) {
  const dir = mkdtempSync(join(tmpdir(), 'gate-drift-'));
  writeFileSync(join(dir, 'pinned'), a);
  writeFileSync(join(dir, 'upstream'), b);
  const r = run('diff', ['-u', '--label', `${label} (pinned)`, '--label', `${label} (upstream)`, join(dir, 'pinned'), join(dir, 'upstream')]);
  if (r.status > 1) throw new Error(`diff failed: ${r.stderr}`);
  return r.stdout;
}

async function main() {
  const pin = readPin();
  const repo = process.env.GITHUB_REPOSITORY;
  if (!repo) throw new Error('GITHUB_REPOSITORY is not set');
  const headSha = gh(['api', `repos/${pin.repo}/commits/${pin.branch}`, '--jq', '.sha']).trim();
  const changed = [];
  for (const f of pin.files) {
    const pinned = fileAt(pin.repo, f.upstream, pin.commit);
    const latest = fileAt(pin.repo, f.upstream, headSha);
    if (pinned !== latest) changed.push({ ...f, diff: unifiedDiff(pinned, latest, f.upstream) });
  }
  const body = issueBody(pin, headSha, changed);
  const open = JSON.parse(gh(['issue', 'list', '-R', repo, '--state', 'open', '--search', `"${ISSUE_TITLE}" in:title`, '--json', 'number,title,body']))
    .find((i) => i.title === ISSUE_TITLE && i.body.includes(MARKER));
  const step = plan(open, body);
  console.log(`upstream ${pin.repo}@${pin.branch} ${headSha}: ${changed.length} file(s) changed; issue action: ${step.action}`);
  if (step.action === 'create') console.log(gh(['issue', 'create', '-R', repo, '--title', ISSUE_TITLE, '--body-file', '-'], body));
  if (step.action === 'update') gh(['issue', 'edit', String(step.number), '-R', repo, '--body-file', '-'], body);
  if (step.action === 'close') gh(['issue', 'close', String(step.number), '-R', repo, '--comment', `Upstream matches the pinned commit again (\`${pin.commit.slice(0, 12)}\`).`]);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  main().catch((err) => {
    console.error(err.message);
    process.exit(1);
  });
}
