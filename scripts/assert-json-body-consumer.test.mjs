// #3368: run the real consumer validator, camunda/assert-json-body (pinned
// 1.8.1, the version camunda/api-test-generator validates responses with),
// against the upstream spec and against the spec derived by
// `nano-response-extensions.mjs --apply-to-spec` (#3341). Records acceptance
// (nano response extensions pass on the derived spec) and rejection (they are
// [EXTRA] upstream; undeclared fields stay [EXTRA] on the derived spec).
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { before, test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { applyToSpec } from './nano-response-extensions.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..');
const require = createRequire(import.meta.url);

let ajb;
try {
  ajb = await import('assert-json-body');
} catch {
  throw new Error('scripts/ dependencies are missing: run `cd scripts && npm ci`');
}

const PINNED = '1.8.1';
const files = {};

function extract(specDir, outDir) {
  const cli = join(dirname(require.resolve('assert-json-body/package.json')), 'dist', 'cli', 'index.js');
  execFileSync(process.execPath, [cli, 'extract', `--specFile=${join(specDir, 'rest-api.yaml')}`], {
    env: { ...process.env, AJB_OUTPUT_DIR: outDir },
    stdio: 'pipe',
  });
  return join(outDir, 'responses.json');
}

before(() => {
  const tmp = mkdtempSync(join(tmpdir(), 'nano-ajb-'));
  applyToSpec(join(ROOT, 'spec'), join(tmp, 'derived-spec'));
  files.upstream = extract(join(ROOT, 'spec'), join(tmp, 'upstream-out'));
  files.derived = extract(join(tmp, 'derived-spec'), join(tmp, 'derived-out'));
});

// EXTRA errors only: bodies are minimal, so missing-required lines are noise.
function extras(which, route, body) {
  const r = ajb.validateResponseShape(route, body, {
    responsesFilePath: files[which],
    throw: false,
    truncateValidationErrors: false,
  });
  return (r.errors ?? []).filter((e) => e.includes('[EXTRA]'));
}

const CREATE = { path: '/process-instances', method: 'POST', status: '200' };
const TOPOLOGY = { path: '/topology', method: 'GET', status: '200' };
const ACTIVATE = { path: '/jobs/activation', method: 'POST', status: '200' };

const CASES = [
  // [name, route, body, EXTRA path, accepted on the derived spec, upstream EXTRA path]
  ['createProcessInstance processCompleted', CREATE, { processCompleted: true }, '/processCompleted', true],
  ['topology nano', TOPOLOGY, { nano: {} }, '/nano', true],
  // The activateJobs `leaseToken` response alias was retired (#3230): the
  // overlay no longer declares it, so the derived spec rejects it too.
  ['activateJobs leaseToken (retired alias)', ACTIVATE, { jobs: [{ leaseToken: 'a' }] }, '/jobs/0/leaseToken', false],
  ['topology notNano', TOPOLOGY, { notNano: 1 }, '/notNano', false],
  ['topology nano.bogus', TOPOLOGY, { nano: { bogus: 1 } }, '/nano/bogus', false, '/nano'],
];

test(`assert-json-body is pinned to ${PINNED}`, () => {
  const pkg = JSON.parse(readFileSync(join(HERE, 'package.json'), 'utf8'));
  assert.equal(pkg.dependencies['assert-json-body'], PINNED);
  assert.equal(require('assert-json-body/package.json').version, PINNED);
});

for (const [name, route, body, path, accepted, upstreamPath = path] of CASES) {
  test(`${name}: upstream rejects ${upstreamPath}; derived ${accepted ? 'accepts' : 'still rejects'} it`, () => {
    const hit = (errs, p) => errs.some((e) => e.startsWith(`[EXTRA] ${p} `));
    assert.ok(hit(extras('upstream', route, body), upstreamPath), `upstream: [EXTRA] ${upstreamPath}`);
    assert.equal(hit(extras('derived', route, body), path), !accepted, `derived: ${path}`);
  });
}

test('derived extraction declares jobLease and fetchedVariables', () => {
  const text = readFileSync(files.derived, 'utf8');
  assert.match(text, /"jobLease"/);
  assert.match(text, /"fetchedVariables"/);
  assert.doesNotMatch(readFileSync(files.upstream, 'utf8'), /"processCompleted"/);
});
