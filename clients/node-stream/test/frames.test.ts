import { describe, expect, it } from 'vitest';

import { falconUrl } from '../src/falconClient.js';
import {
  HEARTBEAT_MAX_MS,
  HEARTBEAT_MIN_MS,
  clampHeartbeatMs,
  encodeClientFrame,
  parseServerFrame,
} from '../src/frames.js';

describe('falconUrl', () => {
  it('maps an http REST base to a ws Falcon URL', () => {
    expect(falconUrl('http://localhost:8080')).toBe('ws://localhost:8080/falcon');
  });

  it('strips a trailing /v2 REST prefix', () => {
    expect(falconUrl('http://localhost:8080/v2')).toBe('ws://localhost:8080/falcon');
  });

  it('maps https to wss and keeps a non-default host/port', () => {
    expect(falconUrl('https://gw.example.com:8443/v2')).toBe(
      'wss://gw.example.com:8443/falcon',
    );
  });

  it('accepts an explicit ws base', () => {
    expect(falconUrl('ws://localhost:9999')).toBe('ws://localhost:9999/falcon');
  });

  it('appends the worker query param when provided', () => {
    expect(falconUrl('http://localhost:8080', 'my-worker')).toBe(
      'ws://localhost:8080/falcon?worker=my-worker',
    );
  });

  it('tolerates trailing slashes', () => {
    expect(falconUrl('http://localhost:8080/')).toBe('ws://localhost:8080/falcon');
  });
});

describe('frame codec', () => {
  it('round-trips a client frame', () => {
    const encoded = encodeClientFrame({ type: 'createInstance', corr: 7, processDefinitionId: 'P' });
    expect(JSON.parse(encoded)).toEqual({ type: 'createInstance', corr: 7, processDefinitionId: 'P' });
  });

  it('parses a typed server frame', () => {
    const frame = parseServerFrame('{"type":"welcome","submissionCredits":256,"heartbeatMs":15000}');
    expect(frame.type).toBe('welcome');
    if (frame.type === 'welcome') {
      expect(frame.submissionCredits).toBe(256);
      expect(frame.heartbeatMs).toBe(15000);
    }
  });

  it('rejects a malformed frame (no type)', () => {
    expect(() => parseServerFrame('{"foo":1}')).toThrow(/malformed server frame/);
  });
});

// CodeQL js/polynomial-redos + js/resource-exhaustion (nanobpm/nano-bpm#2679).
describe('falconUrl trailing-slash trimming', () => {
  it('strips many trailing slashes in linear time', () => {
    const base = `http://h${'/'.repeat(100_000)}x${'/'.repeat(100_000)}`;
    const t0 = Date.now();
    expect(() => falconUrl(base)).not.toThrow();
    expect(Date.now() - t0).toBeLessThan(1000);
    expect(falconUrl('http://h:1/v2///')).toBe('ws://h:1/falcon');
  });
});

describe('clampHeartbeatMs', () => {
  it('disables a non-positive or non-finite cadence', () => {
    expect(clampHeartbeatMs(0)).toBe(0);
    expect(clampHeartbeatMs(-5)).toBe(0);
    expect(clampHeartbeatMs(Number.NaN)).toBe(0);
    expect(clampHeartbeatMs(undefined)).toBe(0);
  });
  it('bounds a server-supplied cadence', () => {
    expect(clampHeartbeatMs(1)).toBe(HEARTBEAT_MIN_MS);
    expect(clampHeartbeatMs(1e12)).toBe(HEARTBEAT_MAX_MS);
    expect(clampHeartbeatMs(5000)).toBe(5000);
  });
});
