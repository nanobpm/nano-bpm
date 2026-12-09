// What counts as a publishing job in .github/workflows — the one definition
// shared by the release guards, so they cannot disagree about it:
//   - scripts/release-ref-gate.test.mjs (#1830): publishes only from a
//     main-reachable release tag;
//   - scripts/security-gate-wiring.test.mjs (#2673): publishes only after the
//     security gate.
import { readFileSync, readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse, stringify } from 'yaml';

export const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
export const WORKFLOWS = join(ROOT, '.github', 'workflows');

/** Lines that publish: npm, GitHub release assets, S3, Maven, crates, a write to another repo, OIDC trusted publishing, a release script. */
export const PUBLISH_SIGNALS = [
  /\bnpm publish\b/,
  /\bgh release (upload|create|edit)\b/,
  /\baws s3 (cp|sync|mv)\b/,
  /\bmvn\b.*\bdeploy\b/,
  /\bcargo publish\b/,
  /x-access-token:/, // credentialed clone of another repo, to push to it
  /^\s*id-token:\s*write\b/, // OIDC trusted publishing (npm, Maven, Pages)
  /\bscripts\/[\w-]*release[\w-]*\.(mjs|js|sh|py)\b/,
];

/** Publishing jobs that are not versioned artifact releases. Each needs a reason. */
export const NON_RELEASE_PUBLISHERS = {
  'pages.yml:deploy':
    'deploys the website from main (push to main / schedule); the github-pages environment, not a release tag, gates it, and it ships no versioned artifact',
};

/**
 * Split a workflow into its jobs: { id, lines }. The workflow is decoded with
 * the YAML parser, not scanned as text, so any valid spelling of the `jobs`
 * map (a quoted key, any indentation, flow style) is seen; each job is then
 * re-emitted canonically (two-space indent, no comments, no folding) so the
 * line-based checks above see one stable shape. Invalid YAML throws: a guard
 * must not pass a workflow it cannot read.
 */
export function jobsOf(text) {
  const jobs = parse(text)?.jobs;
  if (!jobs || typeof jobs !== 'object' || Array.isArray(jobs)) return [];
  return Object.entries(jobs).map(([id, job]) => ({
    id,
    // Drop the `jobs:` and `<id>:` header lines; job keys stay at 4 spaces.
    lines: stringify({ jobs: { [id]: job } }, { indent: 2, lineWidth: 0, minContentWidth: 0 })
      .split('\n')
      .slice(2),
  }));
}

/** Whether a job (from jobsOf) publishes. */
export function publishes(job) {
  return job.lines.some((l) => PUBLISH_SIGNALS.some((re) => re.test(l)));
}

/** Every workflow file name under .github/workflows. */
export function workflowFiles(dir = WORKFLOWS) {
  return readdirSync(dir).filter((f) => /\.ya?ml$/.test(f)).sort();
}

export function readWorkflow(file, dir = WORKFLOWS) {
  return readFileSync(join(dir, file), 'utf8');
}
