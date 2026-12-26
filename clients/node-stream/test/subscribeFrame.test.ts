import { describe, expect, it } from 'vitest';

import { subscribeFrame } from '../src/falconClient.js';

describe('subscribeFrame (single builder for subscribe + reconnect replay)', () => {
  it('carries the tenant scope', () => {
    const f = subscribeFrame({
      jobType: 't',
      jobCredits: 2,
      tenantIds: ['a', 'b'],
      tenantFilter: 'ASSIGNED',
    });
    expect(f.tenantIds).toEqual(['a', 'b']);
    expect(f.tenantFilter).toBe('ASSIGNED');
  });

  it('sends every optional field as explicit null when unset', () => {
    expect(subscribeFrame({ jobType: 't', jobCredits: 1 })).toEqual({
      type: 'subscribe',
      jobType: 't',
      jobCredits: 1,
      worker: null,
      timeout: null,
      fetchVariable: null,
      tenantIds: null,
      tenantFilter: null,
    });
  });
});
