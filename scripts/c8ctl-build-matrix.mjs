#!/usr/bin/env node
// Emits the `build` job matrix of publish-c8ctl-binaries.yml (#2974).
// The single source of the legs is .github/c8ctl-build-matrix.json. On
// pull_request the darwin legs are dropped: they run in the one gated
// `build-darwin-dry-run` job instead. This has to happen when the matrix is
// built, because a matrix `exclude` cannot remove `include` entries (GitHub
// applies `include` after `exclude`).
import { readFileSync, appendFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export const MATRIX_FILE = join(dirname(fileURLToPath(import.meta.url)), '..', '.github', 'c8ctl-build-matrix.json');

export const isDarwin = (leg) => String(leg.target).endsWith('-apple-darwin');

export function buildMatrix(legs, eventName) {
  return eventName === 'pull_request' ? legs.filter((l) => !isDarwin(l)) : legs;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const legs = JSON.parse(readFileSync(MATRIX_FILE, 'utf8'));
  const out = JSON.stringify(buildMatrix(legs, process.env.GITHUB_EVENT_NAME ?? ''));
  console.log(out);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `matrix=${out}\n`);
}
