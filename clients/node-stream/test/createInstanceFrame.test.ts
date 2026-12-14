import { describe, expect, it } from 'vitest';

import { CREATE_INSTANCE_REST_FIELDS, createInstanceFrame } from '../src/falconClient.js';

const rest = {
  businessId: 'order-42',
  operationReference: 7,
  processDefinitionVersion: 2,
  processDefinitionVersionTag: 'v2',
  tags: ['team:alpha'],
  tenantId: '<default>',
  startInstructions: [{ elementId: 'a' }],
  runtimeInstructions: [],
};

describe('createInstanceFrame (single builder for create + createAndAwait, #2619)', () => {
  it('covers every REST field', () => {
    expect([...CREATE_INSTANCE_REST_FIELDS].sort()).toEqual(Object.keys(rest).sort());
  });

  it('carries every REST field on a fire-and-forget create', () => {
    const f = createInstanceFrame(1, { processDefinitionId: 'p', ...rest });
    expect(f).toMatchObject({ type: 'createInstance', corr: 1, processDefinitionId: 'p', ...rest });
    expect(f.awaitCompletion).toBeUndefined();
  });

  it('carries every REST field on an awaited create', () => {
    const f = createInstanceFrame(2, { processDefinitionId: 'p', ...rest }, { requestTimeout: 5 });
    expect(f).toMatchObject({ awaitCompletion: true, requestTimeout: 5, fetchVariables: null, ...rest });
  });

  it('omits unset REST fields so the stream fast path applies', () => {
    expect(createInstanceFrame(3, { processDefinitionId: 'p' })).toEqual({
      type: 'createInstance',
      corr: 3,
      processDefinitionId: 'p',
      processDefinitionKey: null,
      variables: null,
    });
  });
});
