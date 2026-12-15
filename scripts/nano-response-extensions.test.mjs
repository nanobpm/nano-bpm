// #3212: nano's deliberate response extensions are an explicit allowance for
// strict response-schema validation, derived from spec-patches/patches.yaml
// and documented in docs/camunda-compatibility.md.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { loadResponseExtensions, responseExtensions } from './nano-response-extensions.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');

test('the allowance is exactly the deliberate nano response extensions', () => {
  // Adding a response extension is a deliberate act: update this list, the
  // docs, and (for a new field) say why it is not a Camunda parity break.
  assert.deepEqual(loadResponseExtensions(), {
    ActivatedJobResult: ['leaseToken'],
    AgentInstanceHistoryItemResult: ['jobLease'],
    CreateProcessInstanceResult: ['processCompleted'],
    JobSearchResult: ['fetchedVariables'],
    TopologyResponse: ['nano'],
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
