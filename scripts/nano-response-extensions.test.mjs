// #3212: nano's deliberate response extensions are an explicit allowance for
// strict response-schema validation, derived from spec-patches/patches.yaml
// and documented in docs/camunda-compatibility.md.
import assert from 'node:assert/strict';
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { parse } from 'yaml';

import {
  applyToSpec,
  extensionEdits,
  loadResponseExtensions,
  responseExtensions,
  responseSchemas,
} from './nano-response-extensions.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');

test('the allowance is exactly the deliberate nano response extensions', () => {
  // Adding a response extension is a deliberate act: update this list, the
  // docs, and (for a new field) say why it is not a Camunda parity break.
  assert.deepEqual(loadResponseExtensions(), {
    AgentInstanceHistoryItemResult: ['jobLease'],
    BrokerInfo: ['nanoObserver'],
    CreateProcessInstanceResult: ['processCompleted'],
    JobSearchResult: ['fetchedVariables'],
    Partition: ['nanoReplicationLag'],
    TopologyResponse: ['nano'],
    UsageMetricsResponse: ['coverageStartTime', 'incomplete'],
  });
});

test('request-schema and non-property patches are not response extensions', () => {
  assert.deepEqual(
    responseExtensions([
      { target: 'components.schemas.JobCompletionRequest.properties', merge: { leaseToken: {} } },
      { target: 'components.schemas.FooResult.required', append: ['x'] },
      { target: 'components.schemas', merge: { NanoEngineInfo: {} } },
      { target: 'components.schemas.FooResult.properties', merge: { b: {}, a: {} } },
      { target: 'components.schemas.FooResult.properties', merge: { a: {} } },
    ]),
    { FooResult: ['a', 'b'] },
  );
});

test('a schema nested in an upstream response schema is a response schema (#3591)', () => {
  const schemas = responseSchemas('cluster.yaml');
  assert.ok(schemas.has('TopologyResponse'));
  assert.ok(schemas.has('Partition'), 'Partition is reached via TopologyResponse.brokers');
  assert.ok(!responseSchemas('no-such-file.yaml').size);
});

test('docs/camunda-compatibility.md lists every response extension', () => {
  const docs = readFileSync(join(ROOT, 'docs', 'camunda-compatibility.md'), 'utf8');
  const start = docs.indexOf('### Deliberate response extensions');
  assert.ok(start >= 0, 'missing "### Deliberate response extensions" section');
  const section = docs.slice(start, docs.indexOf('\n## ', start));
  for (const [schema, fields] of Object.entries(loadResponseExtensions())) {
    for (const field of fields) {
      assert.match(section, new RegExp(`\\| \`${schema}\` \\| \`${field}\` \\|`), `${schema}.${field}`);
    }
  }
});

// #3232: camunda/api-test-generator validates through camunda/assert-json-body,
// which has no allowance input; it flags every field its spec-derived
// responses.json lacks. The allowance therefore reaches it as a spec with the
// extensions declared (extract from it), checked here against the real spec.
const SPEC = join(ROOT, 'spec');

function specFiles(dir) {
  return readdirSync(dir).filter((f) => f.endsWith('.yaml'));
}

test('--apply-to-spec declares exactly the extensions (and their schemas) and nothing else', () => {
  const out = join(mkdtempSync(join(tmpdir(), 'nano-ext-')), 'spec');
  applyToSpec(SPEC, out);
  const expected = new Map();
  for (const { file, path, key } of extensionEdits(parse(readFileSync(join(ROOT, 'spec-patches', 'patches.yaml'), 'utf8')))) {
    expected.set(file, [...(expected.get(file) ?? []), [...path, key]]);
  }
  for (const file of specFiles(SPEC)) {
    const before = parse(readFileSync(join(SPEC, file), 'utf8'));
    const after = parse(readFileSync(join(out, file), 'utf8'));
    for (const path of expected.get(file) ?? []) {
      let node = after;
      for (const k of path) node = node?.[k];
      assert.ok(node, `${file}: ${path.join('.')} declared`);
      // Remove it again: what remains must equal upstream exactly.
      let parent = after;
      for (const k of path.slice(0, -1)) parent = parent[k];
      delete parent[path.at(-1)];
    }
    assert.deepEqual(after, before, `${file} is otherwise unchanged`);
  }
  const all = [...expected.values()].flat().map((p) => p.at(-1));
  for (const field of ['processCompleted', 'nano', 'NanoEngineInfo', 'jobLease', 'fetchedVariables']) {
    assert.ok(all.includes(field), field);
  }
});

test('extensionEdits follows local $refs to overlay-defined schemas only', () => {
  const edits = extensionEdits([
    { file: 'a.yaml', target: 'components.schemas', merge: { Inner: { $ref: '#/components/schemas/Deep' }, Deep: { type: 'string' }, Unused: {} } },
    { file: 'a.yaml', target: 'components.schemas.FooResponse.properties', merge: { x: { $ref: '#/components/schemas/Inner' }, y: { $ref: '#/components/schemas/Upstream' } } },
    { file: 'a.yaml', target: 'components.schemas.FooRequest.properties', merge: { z: { $ref: '#/components/schemas/Unused' } } },
  ]);
  assert.deepEqual(edits.map((e) => e.key), ['x', 'y', 'Inner', 'Deep']);
});

test('--apply-to-spec refuses an extension that upstream already declares', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-ext-'));
  cpSync(join(SPEC, 'cluster.yaml'), join(dir, 'in', 'cluster.yaml'));
  assert.throws(
    () =>
      applyToSpec(join(dir, 'in'), join(dir, 'out'), [
        { file: 'cluster.yaml', target: 'components.schemas.TopologyResponse.properties', merge: { brokers: {} } },
      ]),
    /already upstream/,
  );
});

test('--apply-to-spec discovers nested response schemas in the supplied spec, not the repo spec', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nano-ext-'));
  mkdirSync(join(dir, 'in'));
  writeFileSync(
    join(dir, 'in', 'only-here.yaml'),
    'components:\n  schemas:\n    WidgetResponse:\n      type: object\n      properties:\n        part:\n          $ref: "#/components/schemas/WidgetPart"\n    WidgetPart:\n      type: object\n      properties:\n        id:\n          type: string\n',
  );
  applyToSpec(join(dir, 'in'), join(dir, 'out'), [
    { file: 'only-here.yaml', target: 'components.schemas.WidgetPart.properties', merge: { lag: { type: 'integer' } } },
  ]);
  const out = parse(readFileSync(join(dir, 'out', 'only-here.yaml'), 'utf8'));
  assert.deepEqual(out.components.schemas.WidgetPart.properties.lag, { type: 'integer' });
});
