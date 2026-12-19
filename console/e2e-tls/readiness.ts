// Readiness probes for the e2e-tls harness (#3763).
//
// A probe must be as strong as the protocol the test then speaks. A bare TCP
// connect is not enough for a TLS listener: Caddy with `tls internal` and an
// empty storage dir opens its socket before it has minted its local CA and the
// `localhost` leaf, and a handshake in that window fails (Chromium reports
// ERR_SSL_PROTOCOL_ERROR on the first request). So TLS endpoints are ready only
// once a full handshake completes and the leaf verifies against the proxy's own
// CA root (#3763, code-scanning alert 52: never disable certificate checks).

import { existsSync, readFileSync } from "node:fs";
import { connect } from "node:net";
import { connect as tlsConnect, type TLSSocket } from "node:tls";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** One attempt: resolves true when a TCP connect to 127.0.0.1:port succeeds. */
function tcpOnce(port: number): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const c = connect(port, "127.0.0.1");
    c.once("connect", () => {
      c.destroy();
      resolve(true);
    });
    c.once("error", () => resolve(false));
  });
}

/**
 * One attempt: resolves true only when a TLS handshake for `servername`
 * completes and the certificate chains to the CA root at `caFile`. A missing
 * root (Caddy has not minted its CA yet), a listener that accepts but never
 * (or wrongly) answers the ClientHello, or an untrusted certificate all count
 * as not ready; `attemptMs` bounds a silent peer.
 */
function tlsOnce(port: number, servername: string, caFile: string, attemptMs: number): Promise<boolean> {
  if (!existsSync(caFile)) return Promise.resolve(false);
  let ca: Buffer;
  try {
    ca = readFileSync(caFile);
  } catch {
    return Promise.resolve(false);
  }
  return new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      s.destroy();
      resolve(ok);
    };
    let s: TLSSocket;
    try {
      s = tlsConnect({ host: "127.0.0.1", port, servername, ca });
    } catch {
      resolve(false);
      return;
    }
    const timer = setTimeout(() => finish(false), attemptMs);
    s.once("secureConnect", () => finish(s.authorized));
    s.once("error", () => finish(false));
    s.once("close", () => finish(false));
  });
}

async function poll(probe: () => Promise<boolean>, fail: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await probe()) return;
    if (Date.now() > deadline) throw new Error(fail);
    await sleep(100);
  }
}

/** Wait until a plain-TCP (HTTP) endpoint accepts connections. */
export function waitForPort(port: number, what: string, timeoutMs = 30_000): Promise<void> {
  return poll(() => tcpOnce(port), `${what} did not listen on ${port}`, timeoutMs);
}

/**
 * Wait until a TLS endpoint completes a handshake for `servername` whose
 * certificate verifies against the CA root PEM at `caFile`.
 */
export function waitForTls(
  port: number,
  what: string,
  caFile: string,
  { servername = "localhost", timeoutMs = 30_000, attemptMs = 2_000 } = {},
): Promise<void> {
  return poll(
    () => tlsOnce(port, servername, caFile, attemptMs),
    `${what} did not complete a verified TLS handshake on ${port}`,
    timeoutMs,
  );
}
