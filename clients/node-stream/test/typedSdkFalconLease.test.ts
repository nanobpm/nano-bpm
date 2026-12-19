// #3714: the typed SDK (`@camunda8/orchestration-cluster-api`) enables leased
// activation over Falcon only when `GET /v2/topology` advertises
// `nano.capabilities: ["falconLease"]`. This drives the real server through the
// typed SDK: `openJobStream` must report `leaseSupported === true`, and a leased
// activation -> complete round trip must finish the instance over Falcon.
//
// Runs against the release binary (like integration.test.ts) or the binary named
// by NANOBPMN_SERVER_BINARY; skipped when neither exists.
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer as netServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { createCamundaClient } from '@camunda8/orchestration-cluster-api';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';

const here = fileURLToPath(new URL('.', import.meta.url));
const BINARY =
  process.env.NANOBPMN_SERVER_BINARY ??
  resolve(here, '../../../server/target/release/nanobpm-gateway-rest-server');
const FIXTURE = join(here, 'fixtures/test-job-process.bpmn');
const PROCESS_ID = 'Process_0f7cr6y';

const haveBinary = (() => {
  try {
    readFileSync(BINARY);
    return true;
  } catch {
    return false;
  }
})();

const describeIf = haveBinary ? describe : describe.skip;

async function freePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const srv = netServer();
    srv.once('error', reject);
    srv.listen(0, () => {
      const addr = srv.address();
      if (addr && typeof addr === 'object') {
        const { port } = addr;
        srv.close(() => resolvePort(port));
      } else {
        srv.close(() => reject(new Error('no port')));
      }
    });
  });
}

async function waitForListening(baseUrl: string, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${baseUrl}/v2/topology`);
      if (res.status < 500) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 150));
  }
  throw new Error(`server did not start within ${timeoutMs}ms`);
}

describeIf('typed SDK leased Falcon activation (real server, #3714)', () => {
  let proc: ChildProcess;
  let dataDir: string;
  let baseUrl: string;

  beforeAll(async () => {
    const port = await freePort();
    baseUrl = `http://localhost:${port}`;
    dataDir = mkdtempSync(join(tmpdir(), 'nanobpmn-typed-sdk-it-'));
    proc = spawn(BINARY, [], {
      // Reserve 0: the round trip must not depend on the host's free disk.
      env: {
        ...process.env,
        PORT: String(port),
        NANOBPMN_DATA_DIR: dataDir,
        NANOBPMN_HISTORY_RESERVE_MB: '0',
      },
      stdio: 'ignore',
    });
    await waitForListening(baseUrl);
  });

  afterAll(() => {
    proc?.kill('SIGKILL');
    if (dataDir) rmSync(dataDir, { recursive: true, force: true });
  });

  it('advertises falconLease in the topology nano block', async () => {
    const res = await fetch(`${baseUrl}/v2/topology`);
    const body = (await res.json()) as { nano?: { falconPath?: string; capabilities?: string[] } };
    expect(body.nano?.falconPath).toBe('/falcon');
    expect(body.nano?.capabilities).toContain('falconLease');
  });

  it('openJobStream reports leaseSupported and completes a leased job over Falcon', async () => {
    const client = createCamundaClient({
      config: {
        CAMUNDA_REST_ADDRESS: `${baseUrl}/v2`,
        CAMUNDA_AUTH_STRATEGY: 'NONE',
      },
    });
    const stream = await client.openJobStream();
    try {
      expect(stream.transport).toBe('falcon');
      expect(stream.leaseSupported).toBe(true);

      await client.deployResourcesFromFiles([FIXTURE]);

      let leased = 0;
      const sub = stream.subscribe({
        type: 'test-job',
        worker: 'typed-sdk-lease-it',
        withLease: true,
        credits: 1,
        onJob: (job) => {
          if ((job as { jobLeaseToken?: string }).jobLeaseToken) leased += 1;
          void job.complete({ done: true });
        },
      });

      const result = await client.createProcessInstance({
        processDefinitionId: PROCESS_ID,
        awaitCompletion: true,
        requestTimeout: 20_000,
      } as never);
      const piKey = (result as { processInstanceKey?: string }).processInstanceKey;
      expect(piKey).toMatch(/^\d+$/);
      // awaitCompletion answers 200 with a key even when its wait times out,
      // so assert the instance really completed (full lease round trip).
      const piRes = await fetch(`${baseUrl}/v2/process-instances/${piKey}`);
      expect(piRes.status).toBe(200);
      const pi = (await piRes.json()) as { state?: string };
      expect(pi.state).toBe('COMPLETED');
      expect(sub.delivered).toBe(1);
      expect(leased).toBe(1);
      sub.unsubscribe();
    } finally {
      stream.close();
      client.stopAllWorkers();
    }
  }, 30_000);
});
