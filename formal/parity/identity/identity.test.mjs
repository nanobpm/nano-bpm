// node --test formal/parity/identity/identity.test.mjs
// Unit tests for the identity differential harness (no Docker, no network
// beyond in-process loopback HTTP servers).
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { test } from 'node:test';

import { authzEnums, compareResults, diff, isEntryPoint, newContext, normalise, substitute, validateScenarios } from './lib.mjs';
import { compareDefaults, flattenConfigprops } from './observe-defaults.mjs';
import { main } from './run.mjs';
import { BPMN, COVERAGE, SCENARIOS } from './scenarios.mjs';

test('normalise replaces keys by first appearance, timestamps and the run suffix', () => {
  const ctx = newContext('r1');
  const a = normalise({ userKey: '2251799813685249', creationTime: '2026-01-02T03:04:05.123Z', username: 'alice-r1' }, ctx);
  const b = normalise({ owner: '2251799813685249', other: '2251799813685250', n: 3, roleKey: 7 }, ctx);
  assert.deepEqual(a, { creationTime: '<timestamp>', userKey: '<key:1>', username: 'alice-<run>' });
  assert.deepEqual(b, { n: 3, other: '<key:2>', owner: '<key:1>', roleKey: '<key:3>' });
});

test('normalised bodies with different keys but the same shape compare equal', () => {
  const n = normalise({ items: [{ processInstanceKey: '1111111111111' }] }, newContext('x'));
  const c = normalise({ items: [{ processInstanceKey: '2251799813685249' }] }, newContext('y'));
  assert.deepEqual(diff(n, c), []);
});

test('diff reports the differing paths', () => {
  assert.deepEqual(diff({ status: 403, body: { title: 'a' } }, { status: 403, body: { title: 'b', x: 1 } }), [
    { path: '$.body.title', nano: 'a', camunda: 'b' },
    { path: '$.body.x', nano: undefined, camunda: 1 },
  ]);
  assert.deepEqual(diff([1], { 0: 1 }), [{ path: '$', nano: [1], camunda: { 0: 1 } }]);
});

test('substitute fails loudly on an unbound variable', () => {
  assert.deepEqual(substitute({ a: ['u-${run}'] }, { run: 'z' }), { a: ['u-z'] });
  assert.throws(() => substitute('${nope}', {}), /unbound/);
});

test('the scenario registry is valid and covers every required area', () => {
  assert.deepEqual(validateScenarios(SCENARIOS, { coverage: COVERAGE }), []);
});

test('validateScenarios rejects an uncovered area and a malformed pending marker', () => {
  const bad = [{ name: 'a', covers: 'x', pending: { issues: [] }, steps: [{ method: 'GET', path: '/v2/topology' }] }];
  const problems = validateScenarios(bad, { coverage: ['x', 'y'] });
  assert.ok(problems.some((p) => p.includes("'y' has no scenario")));
  assert.ok(problems.some((p) => p.includes('pending needs')));
});

test('the scenario BPMN has DI for every flow node and flow', () => {
  for (const id of ['start', 'work', 'review', 'end']) assert.match(BPMN, new RegExp(`bpmnElement="${id}"`));
  for (const id of ['f1', 'f2', 'f3']) assert.match(BPMN, new RegExp(`bpmnElement="${id}"`));
});

test('docs/camunda-compatibility.md lists every recorded Camunda security default', () => {
  const record = JSON.parse(readFileSync(new URL('./camunda-security-defaults.json', import.meta.url), 'utf8'));
  const docs = readFileSync(new URL('../../../docs/camunda-compatibility.md', import.meta.url), 'utf8');
  for (const d of record.defaults) {
    assert.ok(docs.includes(`| \`${d.key}\` | \`${JSON.stringify(d.value)}\` |`), `docs row for ${d.key}`);
  }
});

test('flattenConfigprops + compareDefaults detect drift; unset fields read as null', () => {
  const observed = flattenConfigprops({
    contexts: {
      app: {
        beans: {
          sec: { prefix: 'camunda.security', properties: { authentication: { oidc: { usernameClaim: 'sub', scope: ['openid'] } } } },
          other: { prefix: 'server', properties: { port: 1 } },
        },
      },
    },
  });
  assert.deepEqual(observed, {
    'camunda.security.authentication.oidc.usernameClaim': 'sub',
    'camunda.security.authentication.oidc.scope': ['openid'],
  });
  const recorded = [
    { key: 'camunda.security.authentication.oidc.usernameClaim', value: 'sub' },
    { key: 'camunda.security.authentication.oidc.scope', value: ['openid', 'profile'] },
    { key: 'camunda.security.authentication.oidc.groupsClaim', value: null },
  ];
  assert.deepEqual(compareDefaults(recorded, observed), [
    { key: 'camunda.security.authentication.oidc.scope', recorded: ['openid', 'profile'], observed: ['openid'] },
  ]);
});

// ---- the runner, end to end against two fake backends ----

async function fakeBackend(handler) {
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const out = handler(req, body);
    res.writeHead(out.status, { 'content-type': 'application/json' });
    res.end(out.body === undefined ? '' : JSON.stringify(out.body));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, close: () => new Promise((r) => server.close(r)) };
}

const tiny = (overrides = {}) => [
  {
    name: 'only',
    covers: COVERAGE[0],
    steps: [
      { method: 'POST', path: '/v2/users', body: { username: 'alice-${run}' }, compare: false, expect: 201, save: { k: 'userKey' } },
      { method: 'GET', path: '/v2/users/${k}', as: 'alice' },
    ],
    ...overrides,
  },
  ...COVERAGE.slice(1).map((c) => ({ name: c, covers: c, pending: { issues: [1], reason: 'r' }, steps: [{ method: 'GET', path: '/v2/x' }] })),
];

function backend(keyBase, { forbid = false } = {}) {
  return (req, body) => {
    if (req.method === 'GET' && req.url === '/v2/topology') return { status: 200, body: {} };
    if (req.url === '/v2/users') return { status: 201, body: { userKey: String(keyBase), username: JSON.parse(body).username } };
    if (req.url.startsWith('/v2/users/')) {
      if (forbid) return { status: 403, body: { title: 'FORBIDDEN' } };
      assert.match(req.headers.authorization, /^Basic /);
      return { status: 200, body: { userKey: req.url.split('/').pop(), creationTime: new Date().toISOString() } };
    }
    return { status: 404, body: { title: 'NOT_FOUND' } };
  };
}

test('runner: identical behaviour passes; a differing status fails; pending is Camunda-only', async () => {
  const camunda = await fakeBackend(backend(2251799813685249));
  const nanoSame = await fakeBackend(backend(1111111111111));
  const nanoDiff = await fakeBackend(backend(1111111111111, { forbid: true }));
  try {
    const lines = [];
    const env = { CAMUNDA_REST_ADDRESS: camunda.url, NANO_REST_ADDRESS: nanoSame.url };
    const ok = await main({ argv: ['--require'], env, scenarios: tiny(), log: (l) => lines.push(l), runId: 't' });
    assert.equal(ok.exitCode, 0, lines.join('\n'));
    assert.ok(lines.includes('PASS only'));
    assert.ok(lines.some((l) => l.startsWith('PENDING built-in-roles') === false && l.startsWith('PENDING direct-grant: camunda only')));

    const bad = await main({ argv: [], env: { ...env, NANO_REST_ADDRESS: nanoDiff.url }, scenarios: tiny(), log: () => {}, runId: 't' });
    assert.equal(bad.exitCode, 1);
    const only = bad.report.scenarios.find((s) => s.name === 'only');
    assert.equal(only.verdict, 'mismatch');
    assert.deepEqual(only.comparison.mismatches[0].diffs.find((d) => d.path === '$.status'), { path: '$.status', nano: 403, camunda: 200 });

    // --include-pending reports a pending scenario that already matches.
    const ready = await main({ argv: ['--include-pending', '--scenario', 'wildcard'], env, scenarios: tiny(), log: (l) => lines.push(l), runId: 't' });
    assert.equal(ready.exitCode, 0);
    assert.equal(ready.report.scenarios[0].verdict, 'pending-now-matches');
  } finally {
    await Promise.all([camunda.close(), nanoSame.close(), nanoDiff.close()]);
  }
});

test('runner: a setup step failing on Camunda is a scenario defect, even when pending', async () => {
  const camunda = await fakeBackend(() => ({ status: 400, body: {} }));
  try {
    const scenarios = tiny({ pending: { issues: [1], reason: 'r' } });
    const res = await main({ argv: ['--backend', 'camunda'], env: { CAMUNDA_REST_ADDRESS: camunda.url }, scenarios, log: () => {}, runId: 't' });
    assert.equal(res.exitCode, 1);
    assert.equal(res.report.scenarios[0].verdict, 'scenario-invalid-on-camunda');
  } finally {
    await camunda.close();
  }
});

test('runner: --require fails on an unreachable backend; without it the backend is skipped', async () => {
  const env = { CAMUNDA_REST_ADDRESS: 'http://127.0.0.1:1' };
  const req = await main({ argv: ['--require', '--backend', 'camunda'], env, scenarios: tiny(), log: () => {} });
  assert.equal(req.exitCode, 1);
  const skip = await main({ argv: ['--backend', 'camunda'], env, scenarios: tiny(), log: () => {} });
  assert.equal(skip.exitCode, 0);
});

test('isEntryPoint matches a spaced or symlinked script path and rejects others', async () => {
  const { mkdtempSync, writeFileSync: w, symlinkSync, rmSync } = await import('node:fs');
  const { tmpdir } = await import('node:os');
  const { join } = await import('node:path');
  const { pathToFileURL } = await import('node:url');
  const root = mkdtempSync(join(tmpdir(), 'entry point '));
  try {
    const file = join(root, 'with space.mjs');
    w(file, '');
    const link = join(root, 'link.mjs');
    symlinkSync(file, link);
    const url = pathToFileURL(file).href;
    assert.equal(isEntryPoint(url, file), true);
    assert.equal(isEntryPoint(url, link), true);
    assert.equal(isEntryPoint(url, join(root, 'other.mjs')), false);
    assert.equal(isEntryPoint(url, undefined), false);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test('start-nano.sh derives its grants from authz.rs, which still parses', () => {
  const src = readFileSync(new URL('../../../server/crates/nano-server-net/src/security/authz.rs', import.meta.url), 'utf8');
  const { actions, resourceTypes } = authzEnums(src);
  assert.ok(actions.includes('CLUSTER_PEER') && actions.includes('CREATE_PROCESS_INSTANCE'));
  assert.ok(resourceTypes.includes('PROCESS_DEFINITION') && resourceTypes.includes('CONSOLE'));
  assert.throws(() => authzEnums(src.replace('Self::Admin,', '')), /declares/);
  const script = readFileSync(new URL('./start-nano.sh', import.meta.url), 'utf8');
  assert.match(script, /authzEnums/);
  assert.doesNotMatch(script, /PROCESS_DEFINITION/);
});

test('an unknown --scenario name is rejected, even mixed with valid ones', async () => {
  const lines = [];
  const r = await main({ argv: ['--scenario', 'no-such', '--scenario', SCENARIOS[0].name], env: {}, log: (l) => lines.push(l), runId: 't' });
  assert.equal(r.exitCode, 2);
  assert.ok(lines.some((l) => l.includes('unknown --scenario no-such')));
});

test('deploy steps upload step.bpmn, else scenario.bpmn, else the bpmn option, with ${run} substituted', async () => {
  const { playScenario } = await import('./lib.mjs');
  const uploaded = [];
  const backend = {
    baseUrl: 'http://x',
    fetch: async (_url, init) => {
      const files = init.body.getAll('resources');
      uploaded.push(await files[0].text());
      return new Response('{}', { status: 200 });
    },
  };
  const deploy = { method: 'POST', path: '/v2/deployments', deploy: true, compare: false, expect: 200 };
  const opts = { run: 'r1', actors: { admin: { username: 'a', password: 'b' } }, bpmn: 'option-${run}', pollMs: 0, pollLimit: 1 };
  await playScenario({ name: 's', bpmn: 'scenario-${run}', steps: [{ ...deploy, bpmn: 'step-${run}' }, deploy] }, backend, opts);
  await playScenario({ name: 't', steps: [deploy, { ...deploy, bpmn: 'other-${run}' }] }, backend, opts);
  assert.deepEqual(uploaded, ['step-r1', 'scenario-r1', 'option-r1', 'other-r1']);
});

test('the cross-process leak scenario deploys two distinct processes', async () => {
  const { playScenario } = await import('./lib.mjs');
  const leak = SCENARIOS.find((s) => s.name === 'search-does-not-leak-across-processes');
  const uploaded = [];
  const backend = {
    baseUrl: 'http://x',
    fetch: async (_url, init) => {
      if (init.body instanceof FormData) uploaded.push(await init.body.get('resources').text());
      return new Response('{}', { status: 500 });
    },
  };
  // Play only the deploy steps (every other step would stop on the 500).
  const scenario = { ...leak, steps: leak.steps.filter((st) => st.deploy).map((st) => ({ ...st, expect: 500 })) };
  await playScenario(scenario, backend, { run: 'r1', actors: { admin: { username: 'a', password: 'b' } }, bpmn: BPMN, pollMs: 0, pollLimit: 1 });
  assert.equal(uploaded.length, 2);
  const ids = uploaded.map((x) => /<bpmn:process id="([^"]+)"/.exec(x)?.[1]);
  assert.deepEqual(new Set(ids).size, 2);
  for (const id of ids) assert.ok(id && id.includes('r1') && !id.includes('${run}'), id);
});

test('a poll that exhausts its limit with the condition unmet is a setup failure', async () => {
  const { playScenario } = await import('./lib.mjs');
  const backend = {
    baseUrl: 'http://x',
    fetch: async () => new Response(JSON.stringify({ items: [] }), { status: 200 }),
  };
  const scenario = { name: 's', steps: [{ method: 'POST', path: '/s', body: {}, compare: false, expect: 200, until: { status: 200, minItems: 1 } }] };
  const out = await playScenario(scenario, backend, { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '', pollMs: 0, pollLimit: 3 });
  assert.equal(out.setupFailures.length, 1);
  assert.match(out.setupFailures[0].problem, /not met after 3 polls/);
});

test('a saved setup key is registered, so a compared response echoing a different key mismatches', async () => {
  const { playScenario } = await import('./lib.mjs');
  const mk = (created, echoed) => ({
    baseUrl: 'http://x',
    fetch: async (url) => new Response(JSON.stringify(url.endsWith('/c') ? { thingKey: created } : { thingKey: echoed }), { status: 200 }),
  });
  const scenario = { name: 's', steps: [
    { method: 'POST', path: '/c', body: {}, compare: false, expect: 200, save: { thingKey: 'thingKey' } },
    { method: 'GET', path: '/r' },
  ] };
  const opts = { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '' };
  const nano = await playScenario(scenario, mk('100', '999'), opts);
  const camunda = await playScenario(scenario, mk('2251799813685249', '2251799813685249'), opts);
  assert.equal(compareResults(nano, camunda).ok, false);
});

test('fields: [] compares status only: an empty body equals a JSON body', async () => {
  const { playScenario } = await import('./lib.mjs');
  const mk = (text) => ({ baseUrl: 'http://x', fetch: async () => new Response(text, { status: 401 }) });
  const scenario = { name: 's', steps: [{ method: 'GET', path: '/t', as: 'anonymous', fields: [] }] };
  const opts = { run: 'r', actors: {}, bpmn: '' };
  const a = await playScenario(scenario, mk(''), opts);
  const b = await playScenario(scenario, mk('{"title":"Unauthorized"}'), opts);
  assert.equal(compareResults(a, b).ok, true);
});

test('every compared GET/search after setup writes is preceded by an admin visibility poll', () => {
  for (const name of ['grant-through-group', 'grant-through-role', 'mapping-rule-grant-wiring', 'wildcard-resource-id']) {
    const s = SCENARIOS.find((x) => x.name === name);
    const firstCompared = s.steps.findIndex((st) => st.compare !== false);
    assert.ok(s.steps.slice(0, firstCompared).some((st) => st.until), `${name} has no visibility poll`);
  }
});

test('every compared search is preceded by an admin indexed poll of the same search (create-then-search)', () => {
  for (const s of SCENARIOS) {
    s.steps.forEach((st, i) => {
      if (st.compare === false || st.method !== 'POST' || !st.path.endsWith('/search')) return;
      const poll = s.steps.slice(0, i).some((p) => p.indexed && p.path === st.path && JSON.stringify(p.body) === JSON.stringify(st.body) && !p.as);
      assert.ok(poll, `${s.name}: "${st.name}" searches without first polling the same search until indexed`);
    });
  }
});

test('an indexed poll that misses its deadline reports "not indexed", not a mismatch', async () => {
  const { playScenario } = await import('./lib.mjs');
  const backend = { baseUrl: 'http://x', fetch: async () => new Response('{"items":[]}', { status: 200 }) };
  const scenario = { name: 's', steps: [{ method: 'POST', path: '/v2/users/search', body: {}, compare: false, expect: 200, until: { status: 200, minItems: 1 }, indexed: true }] };
  const out = await playScenario(scenario, backend, { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '', pollMs: 0, pollLimit: 2 });
  assert.match(out.setupFailures[0].problem, /^not indexed: /);
});

test('a poll fails at once on an unexpected status; a later success never hides it', async () => {
  const { playScenario } = await import('./lib.mjs');
  for (const first of [500, 403, 401]) {
    const seq = [new Response('{"title":"boom"}', { status: first }), new Response(JSON.stringify({ items: [{}] }), { status: 200 })];
    let calls = 0;
    const backend = { baseUrl: 'http://x', fetch: async () => seq[calls++] };
    const scenario = { name: 's', steps: [{ method: 'POST', path: '/s', body: {}, compare: false, expect: 200, until: { status: 200, minItems: 1 } }] };
    const out = await playScenario(scenario, backend, { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '', pollMs: 0, pollLimit: 5 });
    assert.equal(calls, 1, `${first}: no further polls`);
    assert.match(out.setupFailures[0].problem, new RegExp(`unexpected status ${first}`));
  }
});

test('a poll waits through 404 and an unmet awaited status', async () => {
  const { playScenario } = await import('./lib.mjs');
  const seq = [new Response('', { status: 404 }), new Response('{"items":[]}', { status: 200 }), new Response('{"items":[{}]}', { status: 200 })];
  let calls = 0;
  const backend = { baseUrl: 'http://x', fetch: async () => seq[calls++] };
  const scenario = { name: 's', steps: [{ method: 'POST', path: '/s', body: {}, compare: false, expect: 200, until: { status: 200, minItems: 1 } }] };
  const out = await playScenario(scenario, backend, { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '', pollMs: 0, pollLimit: 5 });
  assert.equal(calls, 3);
  assert.deepEqual(out.setupFailures, []);
});

test('a dotted field compares paging totals: a leaked count mismatches, cursors do not', async () => {
  const { playScenario } = await import('./lib.mjs');
  const mk = (page) => ({ baseUrl: 'http://x', fetch: async () => new Response(JSON.stringify({ items: [], page }), { status: 200 }) });
  const scenario = { name: 's', steps: [{ method: 'POST', path: '/s', body: {}, fields: ['items', 'page.totalItems', 'page.hasMoreTotalItems'] }] };
  const opts = { run: 'r', actors: { admin: { username: 'a', password: 'b' } }, bpmn: '' };
  const zero = await playScenario(scenario, mk({ totalItems: 0, hasMoreTotalItems: false, endCursor: 'a' }), opts);
  const leak = await playScenario(scenario, mk({ totalItems: 1, hasMoreTotalItems: false, endCursor: 'b' }), opts);
  const otherCursor = await playScenario(scenario, mk({ totalItems: 0, hasMoreTotalItems: false, endCursor: 'zz' }), opts);
  assert.equal(compareResults(zero, leak).ok, false);
  assert.equal(compareResults(zero, otherCursor).ok, true);
});

test('every compared search compares its paging totals', () => {
  for (const s of SCENARIOS) for (const st of s.steps) {
    if (st.compare === false || !/\/search$/.test(st.path) || (st.fields && st.fields.length === 0)) continue;
    assert.ok(st.fields?.includes('page.totalItems'), `${s.name}: "${st.name}" ignores page.totalItems`);
  }
});

test('built-in role reads are preceded by an admin visibility poll of that role', () => {
  const s = SCENARIOS.find((x) => x.name === 'built-in-roles-exist');
  for (const st of s.steps.filter((x) => x.compare !== false)) {
    assert.ok(s.steps.some((p) => p.until && p.method === 'GET' && p.path === st.path), `${st.path} has no visibility poll`);
  }
});

test('every compared job activation compares job identity, not the 200 status alone', () => {
  const steps = SCENARIOS.flatMap((s) => s.steps).filter((st) => st.compare !== false && st.path === '/v2/jobs/activation');
  assert.ok(steps.length > 0);
  for (const st of steps) {
    assert.ok(Array.isArray(st.fields) && st.fields.includes('jobs.0.processInstanceKey'), st.name);
    assert.ok(!st.fields.some((f) => f.endsWith('deadline')), st.name);
  }
});

test('a stalled request times out: its scenario is a reported failure and the run continues', async () => {
  // https://github.com/nanobpm/nano-bpm/issues/2843: a hung backend request
  // must not block the run (and lose its report) until the job timeout.
  const stalled = createServer((req) => {
    if (req.url === '/v2/topology') return req.socket.end('HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}');
    if (req.url.startsWith('/v2/stall')) return; // never answers
    req.socket.end('HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}');
  });
  await new Promise((r) => stalled.listen(0, '127.0.0.1', r));
  const url = `http://127.0.0.1:${stalled.address().port}`;
  try {
    const scenarios = [
      { name: 'hangs', covers: COVERAGE[0], steps: [{ method: 'GET', path: '/v2/stall', as: 'anonymous' }] },
      { name: 'after', covers: COVERAGE[1], steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] },
      ...COVERAGE.slice(2).map((c) => ({ name: c, covers: c, steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] })),
    ];
    const lines = [];
    const started = Date.now();
    const res = await main({
      argv: ['--backend', 'camunda', '--request-timeout-ms', '200', '--scenario', 'hangs', '--scenario', 'after'],
      env: { CAMUNDA_REST_ADDRESS: url },
      scenarios,
      log: (l) => lines.push(l),
      runId: 't',
    });
    assert.ok(Date.now() - started < 5000, 'the stall is bounded by the request deadline');
    assert.equal(res.exitCode, 1);
    const [hangs, after] = res.report.scenarios;
    assert.equal(hangs.verdict, 'request-timeout');
    assert.match(hangs.requestErrors[0].problem, /timed out after 200 ms/);
    assert.equal(after.verdict, 'single-backend', 'the next scenario still ran');
    assert.ok(lines.some((l) => l.startsWith('FAIL hangs: request-timeout')));
  } finally {
    stalled.closeAllConnections();
    await new Promise((r) => stalled.close(r));
  }
});

test('a pending scenario whose request times out on Nano is still a failure', async () => {
  // Through main: the timeout must override the pending scenario's non-failing verdict.
  const stalled = createServer((req) => {
    if (req.url === '/v2/topology') return req.socket.end('HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}');
    if (req.url.startsWith('/v2/stall')) return; // never answers
    req.socket.end('HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}');
  });
  await new Promise((r) => stalled.listen(0, '127.0.0.1', r));
  const url = `http://127.0.0.1:${stalled.address().port}`;
  try {
    const scenarios = [
      {
        name: 'hangs',
        covers: COVERAGE[0],
        pending: { issues: [2843], reason: 'test' },
        steps: [{ method: 'GET', path: '/v2/stall', as: 'anonymous' }],
      },
      { name: 'after', covers: COVERAGE[1], steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] },
      ...COVERAGE.slice(2).map((c) => ({ name: c, covers: c, steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] })),
    ];
    const lines = [];
    const res = await main({
      argv: ['--backend', 'nano', '--include-pending', '--request-timeout-ms', '200', '--scenario', 'hangs', '--scenario', 'after'],
      env: { NANO_REST_ADDRESS: url },
      scenarios,
      log: (l) => lines.push(l),
      runId: 't',
    });
    assert.equal(res.exitCode, 1);
    const [hangs, after] = res.report.scenarios;
    assert.equal(hangs.verdict, 'request-timeout');
    assert.ok(hangs.pending, 'the scenario was pending');
    assert.equal(after.verdict, 'single-backend', 'the next scenario still ran');
  } finally {
    stalled.closeAllConnections();
    await new Promise((r) => stalled.close(r));
  }
});

test('a body that stalls after its headers times out: the deadline covers reading the body', async () => {
  // https://github.com/nanobpm/nano-bpm/issues/2993: headers arrive, the body
  // never finishes. The per-request deadline must abort body consumption too,
  // not only the wait for headers.
  const stalled = createServer((req) => {
    if (req.url.startsWith('/v2/stall')) {
      // Headers plus a partial body, then nothing: the response never completes.
      return req.socket.write('HTTP/1.1 200 OK\r\ncontent-length: 100\r\ncontent-type: application/json\r\n\r\n{"partial":');
    }
    req.socket.end('HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}');
  });
  await new Promise((r) => stalled.listen(0, '127.0.0.1', r));
  const url = `http://127.0.0.1:${stalled.address().port}`;
  try {
    const scenarios = [
      { name: 'hangs', covers: COVERAGE[0], steps: [{ method: 'GET', path: '/v2/stall', as: 'anonymous' }] },
      { name: 'after', covers: COVERAGE[1], steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] },
      ...COVERAGE.slice(2).map((c) => ({ name: c, covers: c, steps: [{ method: 'GET', path: '/v2/ok', as: 'anonymous' }] })),
    ];
    const lines = [];
    const started = Date.now();
    // Independent watchdog: if the deadline stops covering the body, main()
    // would never settle. Fail fast and drop the stalled sockets instead of
    // hanging the suite.
    let watchdog;
    const stuck = new Promise((_, reject) => {
      watchdog = setTimeout(() => {
        stalled.closeAllConnections();
        reject(new Error('main() did not settle within 5000 ms: the deadline does not cover the body'));
      }, 5000);
    });
    let res;
    try {
      res = await Promise.race([
        main({
          argv: ['--backend', 'camunda', '--request-timeout-ms', '200', '--scenario', 'hangs', '--scenario', 'after'],
          env: { CAMUNDA_REST_ADDRESS: url },
          scenarios,
          log: (l) => lines.push(l),
          runId: 't',
        }),
        stuck,
      ]);
    } finally {
      clearTimeout(watchdog);
    }
    assert.ok(Date.now() - started < 5000, 'the body stall is bounded by the request deadline');
    assert.equal(res.exitCode, 1);
    const [hangs, after] = res.report.scenarios;
    assert.equal(hangs.verdict, 'request-timeout');
    assert.match(hangs.requestErrors[0].problem, /timed out after 200 ms/);
    assert.equal(after.verdict, 'single-backend', 'the next scenario still ran');
    assert.ok(lines.some((l) => l.startsWith('FAIL hangs: request-timeout')));
  } finally {
    stalled.closeAllConnections();
    await new Promise((r) => stalled.close(r));
  }
});

test('--request-timeout-ms rejects a non-positive value', async () => {
  await assert.rejects(main({ argv: ['--request-timeout-ms', '0'], env: {}, log: () => {} }), /bad --request-timeout-ms/);
});

test('the task-worker probe activates and completes a job, with a negative probe for a principal without the role', () => {
  const s = SCENARIOS.find((x) => x.name === 'task-worker-activates-and-completes-a-job');
  assert.ok(s);
  const roleAssign = s.steps.findIndex((st) => st.method === 'PUT' && st.path === '/v2/roles/task-worker/users/alice-${run}');
  assert.ok(roleAssign >= 0, 'alice gets the task-worker role');
  assert.ok(!s.steps.some((st) => st.path.includes('bob-${run}') && st.path.startsWith('/v2/roles/')), 'bob has no role');
  const compared = s.steps.filter((st) => st.compare !== false);
  const byActor = (as, suffix) => compared.find((st) => st.as === as && st.path.endsWith(suffix));
  for (const as of ['alice', 'bob']) {
    assert.ok(byActor(as, '/v2/jobs/activation'), `${as} activation is compared`);
    assert.ok(byActor(as, '/completion'), `${as} completion is compared`);
  }
  // bob tries first, so a wrongly allowed activation would take the job and mismatch.
  assert.ok(s.steps.indexOf(byActor('bob', '/v2/jobs/activation')) < s.steps.indexOf(byActor('alice', '/v2/jobs/activation')));
  assert.ok(s.steps.indexOf(byActor('bob', '/completion')) < s.steps.indexOf(byActor('alice', '/completion')));
});

test('completion authorization and cross-process search leaks are covered', () => {
  const byName = (n) => SCENARIOS.find((s) => s.name === n);
  const job = byName('job-completion-needs-grant');
  assert.ok(job.steps.some((st) => st.compare !== false && st.as === 'alice' && /\/v2\/jobs\/.*\/completion$/.test(st.path)));
  const task = byName('user-task-completion-needs-grant');
  assert.ok(task.steps.some((st) => st.compare !== false && st.as === 'alice' && /\/completion$/.test(st.path)));
  const leak = byName('search-does-not-leak-across-processes');
  assert.equal(leak.steps.filter((st) => st.deploy).length, 2);
  assert.ok(leak.steps.filter((st) => st.compare !== false && st.as === 'alice' && st.path.endsWith('/search')).length >= 2);
});
