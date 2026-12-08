// What counts as a publishing job in .github/workflows — the one definition
// shared by the release guards, so they cannot disagree about it:
//   - scripts/release-ref-gate.test.mjs (#1830): publishes only from a
//     main-reachable release tag;
//   - scripts/security-gate-wiring.test.mjs (#2673): publishes only after the
//     security gate.
import { readFileSync, readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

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

/** Split a workflow into its jobs: { id, lines } with comments stripped. */
export function jobsOf(text) {
  const lines = text.split('\n');
  const start = lines.findIndex((l) => /^jobs:\s*$/.test(l));
  if (start < 0) return [];
  const jobs = [];
  for (const raw of lines.slice(start + 1)) {
    if (/^\S/.test(raw)) break; // next top-level key
    const line = raw.replace(/(^|\s)#.*$/, '');
    const head = /^  ([A-Za-z0-9_-]+):\s*$/.exec(line);
    if (head) jobs.push({ id: head[1], lines: [] });
    else if (jobs.length) jobs[jobs.length - 1].lines.push(line);
  }
  return jobs;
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
