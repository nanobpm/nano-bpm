// The live stack for the basic-provider browser checks (#2572):
//
//   browser ──https──▶ TLS-terminating proxy (localhost:P) ──http──▶ gateway
//   browser ──https──▶ "evil" site (127.0.0.1:Q, a different site)
//
// The proxy behaves like Caddy's `reverse_proxy` in front of the gateway: it
// terminates TLS, keeps the client's `Host`, and adds `X-Forwarded-For` /
// `X-Forwarded-Proto`. Because of `X-Forwarded-For` the gateway's loopback
// provider abstains, so every request has to authenticate like a remote one
// (the suite asserts that, so a misconfigured stack cannot pass vacuously).
// The proxy also records what reached the gateway and what it answered, so the
// cross-origin checks can assert the server's decision even where the browser
// hides the response from the attacking page.
//
// Built from Node's standard library only, so the suite needs no proxy binary
// and no network: the TLS certificate is self-signed per run with `openssl`.

import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { mkdtempSync, renameSync, rmSync, writeFileSync, readFileSync } from "node:fs";
import http from "node:http";
import https from "node:https";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";

/** One request that went through the proxy, as the gateway saw and answered it. */
export interface Seen {
  method: string;
  path: string;
  origin: string | undefined;
  secFetchSite: string | undefined;
  /** The request carried an `Authorization` header (the cached credentials). */
  hasAuthorization: boolean;
  /** The request carried the console session cookie. */
  hasSession: boolean;
  upgrade: boolean;
  status: number;
}

export interface Stack {
  /** `https://localhost:P` — the gateway behind the TLS proxy. */
  origin: string;
  /** `https://127.0.0.1:Q` — a different site serving the attack pages. */
  evilOrigin: string;
  /**
   * `https://localhost:Q` — the same attack pages, same-site but cross-origin
   * to the gateway (cookies ignore ports, so a `SameSite=Lax` session cookie
   * IS sent from here: only the gateway's provenance check refuses it).
   */
  sameSiteOrigin: string;
  seen: Seen[];
  /** Replaces the users file (write-then-rename, as an operator would). */
  setUsers(users: Record<string, string>): void;
  stop(): Promise<void>;
}

function hashPassword(bin: string, password: string): string {
  const out = spawnSync(bin, ["security", "hash", "--kind", "password"], {
    input: password,
    encoding: "utf8",
  });
  if (out.error) throw new Error(`security hash failed to spawn: ${out.error.message}`);
  if (out.status !== 0) {
    throw new Error(`security hash failed (${out.status}): ${out.stderr}`);
  }
  return out.stdout.trim();
}

function usersToml(bin: string, users: Record<string, string>): string {
  return Object.entries(users)
    .map(([u, pw]) => `[[user]]\nusername = ${JSON.stringify(u)}\nhash = ${JSON.stringify(hashPassword(bin, pw))}\n`)
    .join("\n");
}

function selfSignedCert(dir: string): { key: Buffer; cert: Buffer } {
  const key = path.join(dir, "key.pem");
  const cert = path.join(dir, "cert.pem");
  const out = spawnSync(
    "openssl",
    [
      "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
      "-nodes", "-days", "1", "-subj", "/CN=localhost",
      "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
      "-keyout", key, "-out", cert,
    ],
    { encoding: "utf8" },
  );
  if (out.error) throw new Error(`openssl failed to spawn: ${out.error.message}`);
  if (out.status !== 0) throw new Error(`openssl failed: ${out.stderr}`);
  return { key: readFileSync(key), cert: readFileSync(cert) };
}

function listen(server: net.Server): Promise<number> {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve((server.address() as net.AddressInfo).port));
  });
}

function groupAlive(pgid: number): boolean {
  try {
    process.kill(-pgid, 0);
    return true;
  } catch (e) {
    // EPERM means a member still exists; only ESRCH means the group is gone.
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

async function waitGroupExit(pgid: number, timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (groupAlive(pgid)) {
    if (Date.now() >= deadline) return false;
    await new Promise((r) => setTimeout(r, 25));
  }
  return true;
}

/**
 * Kills the gateway's whole process group (it is spawned `detached`, so it
 * leads its own group) and waits until every member has exited: SIGTERM, a
 * bounded grace period, then SIGKILL and a second bounded wait. Only after
 * this resolves may the data directory be removed, or a still-running member
 * could keep writing into a deleted directory.
 */
async function killGroup(child: ChildProcess, graceMs: number): Promise<void> {
  const pgid = child.pid;
  if (pgid === undefined) return;
  try {
    process.kill(-pgid, "SIGTERM");
  } catch {
    return; // The group is already gone.
  }
  if (await waitGroupExit(pgid, graceMs)) return;
  try {
    process.kill(-pgid, "SIGKILL");
  } catch {
    return;
  }
  if (!(await waitGroupExit(pgid, 10_000))) {
    throw new Error(`gateway process group ${pgid} survived SIGKILL`);
  }
}

async function bootGateway(
  bin: string,
  dir: string,
  onSpawn: (child: ChildProcess) => void,
): Promise<{ child: ChildProcess; port: number }> {
  const child = spawn(bin, [], {
    detached: true,
    env: {
      PATH: process.env.PATH ?? "",
      HOME: process.env.HOME ?? dir,
      NANOBPMN_JOURNAL: path.join(dir, "journal"),
      NANOBPMN_DATA_DIR: dir,
      NANOBPM_CONFIG: path.join(dir, "security.toml"),
      PORT: "0",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  onSpawn(child);
  const port = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("gateway never reported LISTENING_PORT")), 60_000);
    child.once("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`gateway exited early (${code})`));
    });
    // A spawn failure (ENOENT, EACCES, ...) is emitted as `error`, not `exit`;
    // unhandled, it would crash the Playwright worker and skip teardown.
    child.once("error", (err) => {
      clearTimeout(timer);
      reject(new Error(`gateway failed to spawn: ${err.message}`));
    });
    createInterface({ input: child.stdout! }).on("line", (line) => {
      const m = /^LISTENING_PORT=(\d+)$/.exec(line.trim());
      if (m) {
        clearTimeout(timer);
        resolve(Number(m[1]));
      }
    });
  });
  const deadline = Date.now() + 60_000;
  for (;;) {
    const ok = await new Promise<boolean>((resolve) => {
      http
        .get({ host: "127.0.0.1", port, path: "/health" }, (res) => {
          res.resume();
          resolve(true);
        })
        .on("error", () => resolve(false));
    });
    if (ok) return { child, port };
    if (Date.now() > deadline) throw new Error("gateway never became ready");
    await new Promise((r) => setTimeout(r, 100));
  }
}

const SESSION_COOKIE = "__Host-nano_session=";

function record(req: http.IncomingMessage, upgrade: boolean, status: number): Seen {
  const h = req.headers;
  return {
    method: req.method ?? "",
    path: req.url ?? "",
    origin: h.origin,
    secFetchSite: h["sec-fetch-site"] as string | undefined,
    hasAuthorization: h.authorization !== undefined,
    hasSession: (h.cookie ?? "").includes(SESSION_COOKIE),
    upgrade,
    status,
  };
}

function forwardedHeaders(req: http.IncomingMessage): http.OutgoingHttpHeaders {
  return {
    ...req.headers,
    "x-forwarded-for": req.socket.remoteAddress ?? "127.0.0.1",
    "x-forwarded-proto": "https",
    "x-forwarded-host": req.headers.host,
  };
}

/** The pages the attacking site serves, each aimed at the gateway origin. */
function evilPage(pathname: string, target: string): string | undefined {
  switch (pathname) {
    case "/form":
      // A classic CSRF: an auto-submitted cross-site form POST (no preflight).
      return `<!doctype html><title>form</title>
<form id="f" method="post" action="${target}/v2/process-instances" enctype="text/plain">
<input name='{"processDefinitionId":"x","ignore":"' value='"}'></form>
<script>document.getElementById("f").submit()</script>`;
    case "/fetch":
      // A credentialed cross-origin read attempt (CORS is off, so no-cors).
      return `<!doctype html><title>fetch</title><script>
fetch("${target}/v2/topology", { credentials: "include", mode: "no-cors" })
  .then(() => (document.title = "fetch-done"), () => (document.title = "fetch-error"));
</script>`;
    case "/ws":
      // A cross-origin WebSocket upgrade (cross-site WebSocket hijacking).
      return `<!doctype html><title>ws</title><script>
const ws = new WebSocket("${target.replace("https://", "wss://")}/falcon");
ws.onopen = () => (document.title = "ws-open");
ws.onerror = () => (document.title = "ws-error");
</script>`;
    default:
      return undefined;
  }
}

/**
 * Accumulates an upstream response until its status line (through the first
 * CRLF) is complete. `push` returns `undefined` until then, and afterwards the
 * parsed status (0 if the line is not `HTTP/1.x NNN`) with every byte seen so far.
 */
export function statusLineReader(): { push(chunk: Buffer): { status: number; buffered: Buffer } | undefined } {
  let buf = Buffer.alloc(0);
  return {
    push(chunk) {
      buf = Buffer.concat([buf, chunk]);
      const eol = buf.indexOf("\r\n");
      if (eol < 0) return undefined;
      const line = buf.subarray(0, eol).toString("latin1");
      const status = Number(/^HTTP\/1\.[01] (\d{3})(?: |$)/.exec(line)?.[1] ?? 0);
      return { status, buffered: buf };
    },
  };
}

/**
 * Boots the stack. If any step fails, everything started so far (the
 * gateway's process group, the listening servers, the temp dir) is torn down
 * before the error propagates, exactly as `stop()` does on success.
 */
export async function startStack(
  users: Record<string, string>,
  bin: string | undefined = process.env.NANOBPM_GATEWAY_BIN,
  { termGraceMs = 5_000 }: { termGraceMs?: number } = {},
): Promise<Stack> {
  if (!bin) {
    throw new Error(
      "NANOBPM_GATEWAY_BIN is not set: point it at a gateway binary " +
        "(cd server && cargo build --features console --bin nanobpm-gateway-rest-server)",
    );
  }
  const gatewayBin = bin;
  const dir = mkdtempSync(path.join(process.env.TMPDIR ?? tmpdir(), "nano-basic-e2e-"));
  let child: ChildProcess | undefined;
  const servers: net.Server[] = [];
  // Upgraded (WebSocket) sockets: `closeAllConnections()` does not see them,
  // so teardown destroys them itself or `proxy.close()` would never resolve.
  const upgraded = new Set<net.Socket>();
  const teardown = async () => {
    for (const s of upgraded) s.destroy();
    upgraded.clear();
    for (const s of servers) {
      // `https.Server` is not an `http.Server` subclass, so check both.
      if (s instanceof http.Server || s instanceof https.Server) s.closeAllConnections();
    }
    try {
      await Promise.all(servers.map((s) => new Promise((r) => s.close(r))));
      // Wait for the whole group to exit before removing its data directory.
      if (child !== undefined) await killGroup(child, termGraceMs);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  };
  try {
    const usersFile = path.join(dir, "users.toml");
    const setUsers = (u: Record<string, string>) => {
      const tmp = `${usersFile}.tmp`;
      writeFileSync(tmp, usersToml(gatewayBin, u));
      renameSync(tmp, usersFile);
    };
    setUsers(users);
    writeFileSync(
      path.join(dir, "security.toml"),
      `[security]\nproviders = ["loopback", "basic"]\n\n[security.basic]\nfile = ${JSON.stringify(usersFile)}\n`,
    );
    const tls = selfSignedCert(dir);
    const gw = await bootGateway(gatewayBin, dir, (c) => {
      child = c;
    });
    const seen: Seen[] = [];

    const proxy = https.createServer(tls, (req, res) => {
      const up = http.request(
        { host: "127.0.0.1", port: gw.port, method: req.method, path: req.url, headers: forwardedHeaders(req) },
        (upRes) => {
          seen.push(record(req, false, upRes.statusCode ?? 0));
          res.writeHead(upRes.statusCode ?? 502, upRes.headers);
          upRes.pipe(res);
        },
      );
      up.on("error", () => {
        res.writeHead(502).end();
      });
      req.pipe(up);
    });
    proxy.on("upgrade", (req, client: net.Socket, head: Buffer) => {
      const upstream = net.connect(gw.port, "127.0.0.1", () => {
        const lines = [`${req.method} ${req.url} HTTP/1.1`];
        for (const [k, v] of Object.entries(forwardedHeaders(req))) {
          if (v === undefined) continue;
          for (const one of Array.isArray(v) ? v : [String(v)]) lines.push(`${k}: ${one}`);
        }
        upstream.write(`${lines.join("\r\n")}\r\n\r\n`);
        if (head.length) upstream.write(head);
        // A TCP chunk need not hold the whole status line: buffer through the
        // first CRLF before parsing, so a split line never records status 0.
        const reader = statusLineReader();
        const onData = (chunk: Buffer) => {
          const got = reader.push(chunk);
          if (got === undefined) return;
          upstream.off("data", onData);
          seen.push(record(req, true, got.status));
          client.write(got.buffered);
          upstream.pipe(client);
          client.pipe(upstream);
        };
        upstream.on("data", onData);
      });
      upgraded.add(client);
      upgraded.add(upstream);
      client.once("close", () => upgraded.delete(client));
      upstream.once("close", () => upgraded.delete(upstream));
      const close = () => {
        upstream.destroy();
        client.destroy();
      };
      upstream.on("error", close);
      client.on("error", close);
    });
    servers.push(proxy);
    const proxyPort = await listen(proxy);
    const origin = `https://localhost:${proxyPort}`;

    const evil = https.createServer(tls, (req, res) => {
      const body = evilPage(new URL(req.url ?? "/", "https://x").pathname, origin);
      if (body === undefined) {
        res.writeHead(404).end();
        return;
      }
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" }).end(body);
    });
    servers.push(evil);
    const evilPort = await listen(evil);
    const evilOrigin = `https://127.0.0.1:${evilPort}`;
    const sameSiteOrigin = `https://localhost:${evilPort}`;

    return {
      origin,
      evilOrigin,
      sameSiteOrigin,
      seen,
      setUsers,
      stop: teardown,
    };
  } catch (err) {
    await teardown();
    throw err;
  }
}
