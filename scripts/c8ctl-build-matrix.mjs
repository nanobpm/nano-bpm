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

/**
 * The gated PR darwin dry run builds every darwin leg in one job, so it takes
 * its runner, targets and LTO profile (`lto_fast`, #3742) from the same matrix
 * file. Throws if the darwin legs disagree on the runner or the LTO profile
 * (one job cannot run on two, or build with two release profiles).
 */
export function darwinDryRun(legs) {
  const darwin = legs.filter(isDarwin);
  if (darwin.length === 0) throw new Error('no darwin legs in the build matrix');
  const oses = [...new Set(darwin.map((l) => l.os))];
  if (oses.length !== 1) throw new Error(`darwin legs use more than one runner: ${oses.join(', ')}`);
  const ltos = [...new Set(darwin.map((l) => l.lto_fast === true))];
  if (ltos.length !== 1) throw new Error('darwin legs disagree on lto_fast');
  const targets = darwin.map((l) => l.target);
  return {
    os: oses[0],
    targets: targets.join(','),
    cargoTargets: targets.map((t) => `--target ${t}`).join(' '),
    ltoFast: ltos[0],
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const legs = JSON.parse(readFileSync(MATRIX_FILE, 'utf8'));
  const out = JSON.stringify(buildMatrix(legs, process.env.GITHUB_EVENT_NAME ?? ''));
  console.log(out);
  const d = darwinDryRun(legs);
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(
      process.env.GITHUB_OUTPUT,
      `matrix=${out}\ndarwin_os=${d.os}\ndarwin_targets=${d.targets}\ndarwin_cargo_targets=${d.cargoTargets}\ndarwin_lto_fast=${d.ltoFast}\n`,
    );
  }
}
