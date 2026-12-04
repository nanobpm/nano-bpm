import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

import { afterEach, describe, expect, it } from 'vitest';
import { WebSocketServer, type WebSocket } from 'ws';

import { CommandError, FalconClient } from '../src/falconClient.js';

/** A mock gateway that refuses every command with 429 (#2302 caps). */
function startRefusingGateway(): Promise<{ baseUrl: string; close: () => Promise<void> }> {
  return new Promise((resolve) => {
    const http: Server = createServer();
    const wss = new WebSocketServer({ server: http });
    const sockets: WebSocket[] = [];
    wss.on('connection', (ws) => {
      sockets.push(ws);
      ws.send(JSON.stringify({ type: 'welcome', submissionCredits: 8, heartbeatMs: 0 }));
      ws.on('message', (raw) => {
        const f = JSON.parse(raw.toString()) as { type: string; corr?: number; jobType?: string };
        if (f.type === 'subscribe') {
          ws.send(
            JSON.stringify({
              type: 'commandResult',
              corr: 0,
              status: 429,
              body: { error: 'subscription limit', jobType: f.jobType },
            }),
          );
        } else if (typeof f.corr === 'number') {
          ws.send(JSON.stringify({ type: 'commandResult', corr: f.corr, status: 429, body: 'await cap' }));
        }
      });
    });
    http.listen(0, '127.0.0.1', () => {
      const { port } = http.address() as AddressInfo;
      resolve({
        baseUrl: `http://127.0.0.1:${port}`,
        close: () =>
          new Promise<void>((done) => {
            for (const s of sockets) s.terminate();
            wss.close(() => http.close(() => done()));
          }),
      });
    });
  });
}

describe('command rejections', () => {
  let gw: Awaited<ReturnType<typeof startRefusingGateway>> | undefined;
  const unhandled: unknown[] = [];
  const onUnhandled = (r: unknown) => unhandled.push(r);

  afterEach(async () => {
    process.off('unhandledRejection', onUnhandled);
    unhandled.length = 0;
    if (gw) await gw.close();
  });

  it('a caught await-cap failure leaves no unhandled completion rejection', async () => {
    process.on('unhandledRejection', onUnhandled);
    gw = await startRefusingGateway();
    const client = new FalconClient({ baseUrl: gw.baseUrl, worker: 'w', reconnect: false });
    await client.connect();

    await expect(client.createInstanceAndAwait({ processDefinitionId: 'p' })).rejects.toBeInstanceOf(
      CommandError,
    );
    await expect(client.awaitInstance('1')).rejects.toBeInstanceOf(CommandError);
    await new Promise((r) => setTimeout(r, 20));
    expect(unhandled).toEqual([]);

    await client.close();
  });

  it('surfaces a refused subscription and unrecords its job type', async () => {
    gw = await startRefusingGateway();
    const client = new FalconClient({ baseUrl: gw.baseUrl, worker: 'w', reconnect: false });
    await client.connect();
    const errored = new Promise<Error>((r) => client.once('error', r));
    client.subscribe({ jobType: 'b', jobCredits: 1 });
    const err = await errored;
    expect(err).toBeInstanceOf(CommandError);
    expect((err as CommandError).status).toBe(429);
    expect((client as unknown as { subscriptions: Map<string, unknown> }).subscriptions.has('b')).toBe(false);
    await client.close();
  });
});
