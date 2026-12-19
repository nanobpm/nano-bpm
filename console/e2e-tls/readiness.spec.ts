// Harness readiness probes (#3763): a TCP listener that never completes a TLS
// handshake must not count as a ready TLS proxy.

import { mkdtempSync, writeFileSync } from "node:fs";
import { createServer as createNetServer, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";

import { expect, test } from "@playwright/test";

import { waitForPort, waitForTls } from "./readiness";

function listen(server: Server): Promise<number> {
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () => {
      const a = server.address();
      resolve(typeof a === "object" && a ? a.port : 0);
    }),
  );
}

// A real but unrelated CA root: these peers never get as far as a certificate.
const caFile = join(mkdtempSync(join(tmpdir(), "nano-e2e-tls-ca-")), "root.crt");
writeFileSync(caFile, rootCertificates[0] ?? "");

test.describe("readiness probes", () => {
  test("a TLS endpoint whose CA root does not exist yet is not ready", async () => {
    const server = createNetServer((s) => s.destroy());
    const port = await listen(server);
    try {
      await expect(
        waitForTls(port, "no-ca", "/nonexistent/root.crt", { timeoutMs: 500, attemptMs: 100 }),
      ).rejects.toThrow(/did not complete a verified TLS handshake/);
    } finally {
      server.close();
    }
  });

  test("a TCP listener that never handshakes is not a ready TLS proxy", async () => {
    const sockets: Socket[] = [];
    // Accepts connections, never answers the ClientHello: Caddy before its cert exists.
    const server = createNetServer((s) => {
      sockets.push(s);
      s.resume();
    });
    const port = await listen(server);
    try {
      await waitForPort(port, "tcp", 1_000); // TCP alone says "ready"…
      await expect(waitForTls(port, "silent", caFile, { timeoutMs: 1_000, attemptMs: 200 })).rejects.toThrow(
        /did not complete a verified TLS handshake/,
      );
    } finally {
      for (const s of sockets) s.destroy();
      server.close();
    }
  });

  test("a listener that drops the connection is not a ready TLS proxy", async () => {
    const server = createNetServer((s) => s.destroy());
    const port = await listen(server);
    try {
      await expect(waitForTls(port, "dropping", caFile, { timeoutMs: 1_000, attemptMs: 200 })).rejects.toThrow();
    } finally {
      server.close();
    }
  });
});
