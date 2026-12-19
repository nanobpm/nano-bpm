// Readiness probes for the e2e-tls harness (#3763).
//
// A probe must be as strong as the protocol the test then speaks. A bare TCP
// connect is not enough for a TLS listener: Caddy with `tls internal` and an
// empty storage dir opens its socket before it has minted its local CA and the
// `localhost` leaf, and a handshake in that window fails (Chromium reports
// ERR_SSL_PROTOCOL_ERROR on the first request). So TLS endpoints are ready only
// once a full handshake completes.

import { connect } from "node:net";
import { connect as tlsConnect } from "node:tls";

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
 * completes. A listener that accepts but never (or wrongly) answers the
 * ClientHello counts as not ready; `attemptMs` bounds a silent peer.
 */
function tlsOnce(port: number, servername: string, attemptMs: number): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      s.destroy();
      resolve(ok);
    };
    // The cert is from Caddy's internal CA, never in a trust store; the
    // browser context sets ignoreHTTPSErrors, so only the handshake matters.
    const s = tlsConnect({ host: "127.0.0.1", port, servername, rejectUnauthorized: false });
    const timer = setTimeout(() => finish(false), attemptMs);
    s.once("secureConnect", () => finish(true));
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

/** Wait until a TLS endpoint completes a handshake for `servername`. */
export function waitForTls(
  port: number,
  what: string,
  { servername = "localhost", timeoutMs = 30_000, attemptMs = 2_000 } = {},
): Promise<void> {
  return poll(
    () => tlsOnce(port, servername, attemptMs),
    `${what} did not complete a TLS handshake on ${port}`,
    timeoutMs,
  );
}
