// Guard (#2673): no job publishes a release without passing the security gate.
// Rule and rationale: scripts/security-gate-wiring.mjs.
//
// Run: npm ci --prefix scripts && node --test scripts/security-gate-wiring.test.mjs
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { allViolations, tagTriggered, violations } from './security-gate-wiring.mjs';
import { jobsOf, publishes, readWorkflow, workflowFiles } from './lib-publish-jobs.mjs';

const gate = (extra = '') => [
  '  security-gate:',
  "    if: startsWith(github.ref, 'refs/tags/v')",
  '    permissions:',
  '      contents: read',
  '      security-events: read',
  '    uses: ./.github/workflows/security-gate.yml',
  '    with:',
  '      mode: enforce',
  '      ref: refs/heads/main',
  '      sha: ${{ github.sha }}',
  '      override-reason: ${{ vars.SECURITY_GATE_OVERRIDE_REASON }}',
  '      override-expires: ${{ vars.SECURITY_GATE_OVERRIDE_EXPIRES }}',
  extra,
  '    secrets:',
  '      RELEASE_APP_PRIVATE_KEY: ${{ secrets.RELEASE_APP_PRIVATE_KEY }}',
].filter(Boolean);
const wf = (...jobs) => ['on:', '  push:', "    tags: ['v*']", 'jobs:', ...jobs.flat()].join('\n');
const publish = (needs, cond = "startsWith(github.ref, 'refs/tags/v')") => [
  '  publish:',
  `    needs: ${needs}`,
  `    if: ${cond}`,
  '    runs-on: ubuntu-24.04',
  '    steps:',
  '      - run: npm publish --access public',
];
const build = (needs) => ['  build:', ...(needs ? [`    needs: ${needs}`] : []), '    runs-on: ubuntu-24.04', '    steps:', '      - run: make'];

test('a publish job that does not need the gate is flagged', () => {
  const v = violations('x.yml', wf(gate(), build(), publish('build')));
  assert.equal(v.length, 1);
  assert.match(v[0], /x\.yml:publish publishes without/);
});

test('publishing jobs are found in any valid YAML spelling of the jobs map', () => {
  const quoted = wf(build(), publish('build')).replace('\njobs:\n', '\n"jobs":\n');
  assert.equal(violations('x.yml', quoted).length, 1);
  const deep = ['on: push', "'jobs':", '    "publish":', '        runs-on: ubuntu-24.04', '        steps:', '            - run: npm publish # ship'].join('\n');
  assert.deepEqual(jobsOf(deep).map((j) => j.id), ['publish']);
  assert.equal(violations('x.yml', deep).length, 1);
  const flow = 'on: push\njobs: { publish: { runs-on: ubuntu-24.04, steps: [ { run: cargo publish } ] } }';
  assert.equal(violations('x.yml', flow).length, 1);
  // A commented-out publish is not a publish.
  assert.equal(jobsOf('on: push\njobs:\n  b:\n    steps:\n      - run: make # npm publish').filter(publishes).length, 0);
});

test('a publish job without any gate in the workflow is flagged', () => {
  assert.equal(violations('x.yml', wf(build(), publish('build'))).length, 1);
});

test('direct and transitive needs both satisfy the rule', () => {
  assert.deepEqual(violations('x.yml', wf(gate(), build(), publish('[build, security-gate]'))), []);
  assert.deepEqual(violations('x.yml', wf(gate(), build('security-gate'), publish('build'))), []);
});

test('a status-function `if:` must require the gate result explicitly', () => {
  assert.equal(violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', '${{ !cancelled() }}'))).length, 1);
  assert.equal(violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', '${{ always() }}'))).length, 1);
  // Actions function names are case-insensitive.
  for (const fn of ['!CANCELLED()', 'Always()', 'FAILURE()', 'Success()']) {
    assert.equal(violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', `\${{ ${fn} }}`))).length, 1, fn);
  }
  assert.deepEqual(
    violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', "${{ !cancelled() && needs.security-gate.result == 'success' }}"))),
    [],
  );
  assert.deepEqual(
    violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', "${{ always() && (needs.security-gate.result == 'success') && (needs.build.result == 'success' || needs.build.result == 'skipped') }}"))),
    [],
  );
  // Gate success must be a mandatory conjunct: OR branches, negation and a
  // comparison nested inside an OR all let the job run after the gate fails.
  for (const cond of [
    "${{ !cancelled() || needs.security-gate.result == 'success' }}",
    "${{ always() && (needs.security-gate.result == 'success' || needs.build.result == 'success') }}",
    "${{ always() && !(needs.security-gate.result == 'success') }}",
    "${{ always() && needs.security-gate.result != 'success' }}",
    "${{ (always() && needs.security-gate.result == 'success') || failure() }}",
    // Quoted parentheses must not unbalance the unwrapping.
    "${{ (needs.security-gate.result == 'success' && contains(github.event.head_commit.message, '(')) || always() }}",
    "${{ (needs.security-gate.result == 'success' && contains(github.event.head_commit.message, ')')) || always() }}",
    // A mixed template/literal condition is truthy literal text.
    "${{ always() }} && needs.security-gate.result == 'success'",
    "always() && ${{ needs.security-gate.result == 'success' }}",
  ]) {
    assert.equal(violations('x.yml', wf(gate(), build(), publish('[build, security-gate]', cond))).length, 1, cond);
  }
});

test('the gate call must pass mode, overrides, key, permissions and the main ref for tags', () => {
  const bad = wf(
    [
      '  security-gate:',
      '    uses: ./.github/workflows/security-gate.yml',
      '    with:',
      '      mode: reprot',
    ],
    publish('security-gate'),
  );
  const v = violations('x.yml', bad).join('\n');
  for (const want of [/mode/, /override-reason/, /override-expires/, /RELEASE_APP_PRIVATE_KEY/, /security-events/, /refs\/heads\/main/, /github\.sha/]) {
    assert.match(v, want);
  }
});

test('a gate call in report mode is flagged (#2682: publishes are enforced)', () => {
  const v = violations('x.yml', wf(gate().map((l) => l.replace('mode: enforce', 'mode: report')), publish('security-gate')));
  assert.equal(v.length, 1);
  assert.match(v[0], /mode/);
});

test('the dispatch-input mode is only allowed in the manual check (#2682)', () => {
  const dispatch = gate().map((l) => l.replace('mode: enforce', "mode: ${{ inputs.mode || 'report' }}"));
  const v = violations('release.yml', wf(dispatch, publish('security-gate')));
  assert.equal(v.length, 1);
  assert.match(v[0], /mode/);
  const m = violations('.github/workflows/security-gate-check.yml', wf(dispatch));
  assert.deepEqual(m.filter((x) => /mode/.test(x)), []);
});

test('every publishing job in every workflow passes the security gate', () => {
  assert.deepEqual(allViolations(), []);
});

test('the guard is not vacuous: the known release workflows are seen as publishing', () => {
  const publishing = workflowFiles().flatMap((f) => jobsOf(readWorkflow(f)).filter(publishes).map((j) => `${f}:${j.id}`));
  for (const f of [
    'publish-c8ctl-binaries.yml',
    'publish-processos-binaries.yml',
    'release-ai-assert-npm.yml',
    'release-bojtos-npm.yml',
    'release-engine-testkit-npm.yml',
    'release-nano-app-schema-npm.yml',
    'release-nano-bernd-jvm.yml',
    'release-nano-bernd-npm.yml',
  ]) {
    assert.ok(publishing.includes(`${f}:publish`), f);
  }
});

test('every tag-capable push trigger is treated as tag-triggered', () => {
  for (const on of ['push', ['push'], ['pull_request', 'push'], { push: null }, { push: { tags: ['v*'] } },
    { push: { 'tags-ignore': ['x*'] } }, { push: { paths: ['src/**'] } }, { push: { branches: ['main'], tags: ['v*'] } }]) {
    assert.equal(tagTriggered({ on }), true, JSON.stringify(on));
  }
  for (const on of ['pull_request', ['workflow_dispatch'], { push: { branches: ['main'] } }, { push: { 'branches-ignore': ['x'] } }, { workflow_dispatch: null }]) {
    assert.equal(tagTriggered({ on }), false, JSON.stringify(on));
  }
  // The gate call in such a workflow must check main at the tagged sha.
  const noRef = wf(gate().filter((l) => !/^ {6}(ref|sha):/.test(l)), publish('security-gate')).replace("on:\n  push:\n    tags: ['v*']", 'on: [push]');
  assert.equal(violations('x.yml', noRef).filter((v) => /tag-triggered/.test(v)).length, 2);
});
