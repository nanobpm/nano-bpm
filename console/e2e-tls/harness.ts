// Real-process harness for the console-login TLS e2e (#2855).
//
// Every piece is a real process or a real socket — nothing is stubbed in the
// browser:
//
// - a mock OpenID Connect provider (this file, plain `node:http`): discovery,
//   JWKS, an `/authorize` page the user clicks through, and the
//   authorization-code token endpoint with PKCE (S256) and `nonce`, signing
//   ES256 ID tokens. It listens on `http://127.0.0.1:<port>`, so it is a
//   different *site* from the console (`https://localhost:<port>`) and every
//   hop back to the callback is a genuine cross-site navigation;
// - the gateway binary (`NANO_GATEWAY_BIN`), configured through `NANOBPM_CONFIG`;
// - Caddy (`CADDY_BIN`, default `caddy` on PATH) terminating TLS with its
//   internal CA in front of the gateway, adding `X-Forwarded-For/-Proto/-Host`
//   as any reverse proxy does.
//
// The binaries are required, never skipped: a run without them fails loudly
// rather than passing vacuously.

import { spawn, type ChildProcess } from "node:child_process";
import { createHash, generateKeyPairSync, randomBytes, sign, type KeyObject } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { createServer as createNetServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { waitForPort, waitForTls } from "./readiness";

/** The OIDC client id the console registers with the IdP. */
export const CLIENT_ID = "nano-console";
/** The API audience the gateway accepts bearer tokens for. */
export const AUDIENCE = "nano-api";

function required(name: string, fallback?: string): string {
  const v = process.env[name] ?? fallback;
  if (!v) {
    throw new Error(`${name} is not set: point it at the binary (see console/e2e-tls/README.md)`);
  }
  return v;
}

/** A free TCP port on 127.0.0.1 (bound and released). */
export async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = createNetServer();
    s.once("error", reject);
    s.listen(0, "127.0.0.1", () => {
      const addr = s.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      s.close(() => resolve(port));
    });
  });
}

const b64url = (b: Buffer | string) => Buffer.from(b).toString("base64url");

async function readBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  for await (const c of req) chunks.push(c as Buffer);
  return Buffer.concat(chunks).toString("utf8");
}

interface PendingCode {
  clientId: string;
  redirectUri: string;
  challenge: string;
  nonce: string;
}

/** A running mock IdP. */
export class MockIdp {
  readonly issuer: string;
  /** Lifetime of the next ID tokens, in seconds. */
  idTokenTtl = 300;
  /** The `sub` the `/authorize` page signs in. */
  user = "alice";
  private readonly codes = new Map<string, PendingCode>();
  private readonly key: KeyObject;
  private readonly jwk: Record<string, unknown>;

  private constructor(
    private readonly server: Server,
    port: number,
    key: KeyObject,
    jwk: Record<string, unknown>,
  ) {
    this.issuer = `http://127.0.0.1:${port}`;
    this.key = key;
    this.jwk = jwk;
  }

  static async start(): Promise<MockIdp> {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const jwk = { ...publicKey.export({ format: "jwk" }), kid: "e2e-key-1", alg: "ES256", use: "sig" };
    const server = createServer();
    const port = await new Promise<number>((resolve) =>
      server.listen(0, "127.0.0.1", () => {
        const a = server.address();
        resolve(typeof a === "object" && a ? a.port : 0);
      }),
    );
    const idp = new MockIdp(server, port, privateKey, jwk);
    server.on("request", (req, res) => {
      idp.handle(req).then(
        ({ status, headers, body }) => {
          res.writeHead(status, headers);
          res.end(body);
        },
        (e: unknown) => {
          res.writeHead(500);
          res.end(String(e));
        },
      );
    });
    return idp;
  }

  /** The `[[security.oidc]]` + console-login TOML for this IdP. */
  toml(redirectUri: string): string {
    return [
      "[[security.oidc]]",
      'name = "e2e"',
      `issuer = "${this.issuer}"`,
      `audiences = ["${AUDIENCE}"]`,
      "",
      "[security.oidc.console-login]",
      `client-id = "${CLIENT_ID}"`,
      `redirect-uri = "${redirectUri}"`,
      "",
    ].join("\n");
  }

  private signJwt(claims: Record<string, unknown>): string {
    const header = b64url(JSON.stringify({ alg: "ES256", typ: "JWT", kid: this.jwk.kid }));
    const payload = b64url(JSON.stringify(claims));
    const input = `${header}.${payload}`;
    const sig = sign("sha256", Buffer.from(input), { key: this.key, dsaEncoding: "ieee-p1363" });
    return `${input}.${b64url(sig)}`;
  }

  private async handle(
    req: IncomingMessage,
  ): Promise<{ status: number; headers: Record<string, string>; body: string }> {
    const url = new URL(req.url ?? "/", this.issuer);
    const json = (status: number, v: unknown) => ({
      status,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(v),
    });
    if (req.method === "GET" && url.pathname === "/.well-known/openid-configuration") {
      return json(200, {
        issuer: this.issuer,
        jwks_uri: `${this.issuer}/jwks`,
        authorization_endpoint: `${this.issuer}/authorize`,
        token_endpoint: `${this.issuer}/token`,
        response_types_supported: ["code"],
        code_challenge_methods_supported: ["S256"],
        id_token_signing_alg_values_supported: ["ES256"],
        token_endpoint_auth_methods_supported: ["none", "client_secret_basic"],
      });
    }
    if (req.method === "GET" && url.pathname === "/jwks") {
      return json(200, { keys: [this.jwk] });
    }
    if (req.method === "GET" && url.pathname === "/authorize") {
      // A real sign-in page, so the user (the test) clicks through it and the
      // return to the console is a user-driven cross-site navigation.
      const q = url.searchParams;
      if (q.get("response_type") !== "code" || q.get("code_challenge_method") !== "S256") {
        return { status: 400, headers: {}, body: "unsupported request" };
      }
      const code = `code-${randomBytes(16).toString("hex")}`;
      this.codes.set(code, {
        clientId: q.get("client_id") ?? "",
        redirectUri: q.get("redirect_uri") ?? "",
        challenge: q.get("code_challenge") ?? "",
        nonce: q.get("nonce") ?? "",
      });
      const back = new URL(q.get("redirect_uri") ?? "");
      back.searchParams.set("code", code);
      back.searchParams.set("state", q.get("state") ?? "");
      const href = back.toString().replace(/&/g, "&amp;").replace(/"/g, "&quot;");
      return {
        status: 200,
        headers: { "content-type": "text/html; charset=utf-8" },
        body: `<!doctype html><title>Mock IdP</title><h1>Mock IdP</h1><a id="approve" href="${href}">Sign in as ${this.user}</a>`,
      };
    }
    if (req.method === "POST" && url.pathname === "/token") {
      const form = new URLSearchParams(await readBody(req));
      const p = this.codes.get(form.get("code") ?? "");
      this.codes.delete(form.get("code") ?? "");
      const challenge = b64url(createHash("sha256").update(form.get("code_verifier") ?? "").digest());
      if (
        form.get("grant_type") !== "authorization_code" ||
        !p ||
        p.clientId !== form.get("client_id") ||
        p.redirectUri !== form.get("redirect_uri") ||
        p.challenge !== challenge
      ) {
        return json(400, { error: "invalid_grant" });
      }
      const now = Math.floor(Date.now() / 1000);
      const idToken = this.signJwt({
        iss: this.issuer,
        aud: CLIENT_ID,
        sub: this.user,
        iat: now,
        exp: now + this.idTokenTtl,
        nonce: p.nonce,
      });
      const accessToken = this.signJwt({ iss: this.issuer, aud: AUDIENCE, sub: this.user, iat: now, exp: now + 300 });
      return json(200, { access_token: accessToken, id_token: idToken, token_type: "Bearer", expires_in: 300 });
    }
    return { status: 404, headers: {}, body: "not found" };
  }

  async stop(): Promise<void> {
    await new Promise<void>((r) => this.server.close(() => r()));
  }
}

function kill(child: ChildProcess): Promise<void> {
  return new Promise((resolve) => {
    // A child that never spawned (ENOENT/EACCES: no pid) never emits `exit`.
    if (child.pid === undefined || child.exitCode !== null || child.signalCode !== null) return resolve();
    child.once("exit", () => resolve());
    child.kill("SIGKILL");
  });
}

/** A running gateway. */
export class Gateway {
  private constructor(
    private readonly child: ChildProcess,
    readonly port: number,
    private readonly dir: string,
  ) {}

  /** The gateway's own (plain-HTTP, loopback) origin. */
  get direct(): string {
    return `http://127.0.0.1:${this.port}`;
  }

  static async boot(toml: string, env: Record<string, string> = {}): Promise<Gateway> {
    const bin = required("NANO_GATEWAY_BIN");
    // Startup can fail after the spawn (timeout, early exit, port never
    // opens): this method owns the child and dir until it returns, so it
    // cleans them up before rethrowing (no leak on a failed boot).
    const dir = mkdtempSync(join(tmpdir(), "nano-e2e-tls-gw-"));
    let child: ChildProcess | undefined;
    try {
      const config = join(dir, "security.toml");
      writeFileSync(config, toml);
      const childEnv: Record<string, string | undefined> = { ...process.env };
      for (const v of ["NANOBPM_API_TOKEN", "NANOBPM_CONFIG", "NANOBPMN_CLUSTER_SECRET", "NANOBPM_LISTEN", "NANOBPM_CONSOLE_REMOTE", NANOBPM_TRUSTED_PROXIES]) {
        delete childEnv[v];
      }
      const proc = spawn(bin, [], {
        stdio: ["ignore", "pipe", "inherit"],
        env: {
          ...childEnv,
          NANOBPMN_JOURNAL: join(dir, "journal"),
          NANOBPMN_DATA_DIR: dir,
          NANOBPM_CONFIG: config,
          PORT: "0",
          ...env,
        },
      });
      child = proc;
      const port = await new Promise<number>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("gateway did not report LISTENING_PORT")), 60_000);
        let buf = "";
        proc.stdout?.on("data", (d: Buffer) => {
          buf += d.toString("utf8");
          const m = /LISTENING_PORT=(\d+)/.exec(buf);
          if (m) {
            clearTimeout(timer);
            resolve(Number(m[1]));
          }
        });
        proc.once("exit", (code) => {
          clearTimeout(timer);
          reject(new Error(`gateway exited (${code}) before listening`));
        });
        // A missing/non-executable binary emits `error`, not `exit`.
        proc.once("error", (err) => {
          clearTimeout(timer);
          reject(new Error(`gateway failed to start: ${err.message}`));
        });
      });
      // Keep draining stdout so the pipe never fills and blocks the gateway.
      proc.stdout?.resume();
      await waitForPort(port, "gateway");
      return new Gateway(proc, port, dir);
    } catch (e) {
      if (child) await kill(child);
      rmSync(dir, { recursive: true, force: true });
      throw e;
    }
  }

  async stop(): Promise<void> {
    await kill(this.child);
    rmSync(this.dir, { recursive: true, force: true });
  }
}

const NANOBPM_TRUSTED_PROXIES = "NANOBPM_TRUSTED_PROXIES";

/** Caddy terminating TLS for `https://localhost:<port>` in front of `upstream`. */
export class Proxy {
  private constructor(
    private readonly child: ChildProcess,
    readonly port: number,
    private readonly dir: string,
    readonly hosts: string[],
  ) {}

  /** The public (TLS) origin the browser uses (its first host). */
  get origin(): string {
    return this.originOf(this.hosts[0]);
  }

  /** The public (TLS) origin of `host`, one of the hosts it serves. */
  originOf(host: string): string {
    return `https://${host}:${this.port}`;
  }

  /**
   * Starts Caddy on one port serving every name in `hosts` (default
   * `localhost`) with its internal CA. Names other than `localhost` must be
   * mapped to 127.0.0.1 in the browser (see `hostResolverArgs`).
   */
  static async start(upstreamPort: number, port?: number, hosts: string[] = ["localhost"]): Promise<Proxy> {
    const bin = required("CADDY_BIN", "caddy");
    const listen = port ?? (await freePort());
    const dir = mkdtempSync(join(tmpdir(), "nano-e2e-tls-caddy-"));
    let child: ChildProcess | undefined;
    try {
      const caddyfile = join(dir, "Caddyfile");
      // `local_certs` + `skip_install_trust`: Caddy's internal CA, never touching
      // the host trust store (the browser context sets ignoreHTTPSErrors).
      // `admin off`: no admin listener to collide between parallel proxies.
      writeFileSync(
        caddyfile,
        [
          "{",
          "\tadmin off",
          "\tlocal_certs",
          "\tskip_install_trust",
          "\tauto_https disable_redirects",
          `\tstorage file_system ${join(dir, "data")}`,
          "\tservers {",
          "\t\tprotocols h1 h2",
          "\t}",
          "}",
          `${hosts.map((h) => `https://${h}:${listen}`).join(", ")} {`,
          "\tbind 127.0.0.1",
          "\ttls internal",
          `\treverse_proxy 127.0.0.1:${upstreamPort}`,
          "}",
          "",
        ].join("\n"),
      );
      const proc = spawn(bin, ["run", "--config", caddyfile, "--adapter", "caddyfile"], {
        stdio: ["ignore", "ignore", "ignore"],
        env: { ...process.env, HOME: dir, XDG_DATA_HOME: join(dir, "xdg-data"), XDG_CONFIG_HOME: join(dir, "xdg-config") },
      });
      child = proc;
      const exited = new Promise<never>((_, reject) => {
        proc.once("exit", (code) => reject(new Error(`caddy exited (${code}) before listening`)));
        // A missing/non-executable binary emits `error`, not `exit`.
        proc.once("error", (err) => reject(new Error(`caddy failed to start: ${err.message}`)));
      });
      // TLS, not TCP: Caddy listens before its internal cert exists (#3763).
      // Verified against Caddy's own root, written under its storage dir.
      const caRoot = join(dir, "data", "pki", "authorities", "local", "root.crt");
      for (const servername of hosts) {
        await Promise.race([waitForTls(listen, "caddy", caRoot, { servername }), exited]);
      }
      return new Proxy(proc, listen, dir, hosts);
    } catch (e) {
      // As in Gateway.boot: a failed readiness check would leave the child
      // and dir unowned, so kill and remove them before rethrowing.
      if (child) await kill(child);
      rmSync(dir, { recursive: true, force: true });
      throw e;
    }
  }

  async stop(): Promise<void> {
    await kill(this.child);
    rmSync(this.dir, { recursive: true, force: true });
  }
}

/** IdP + gateway + proxy wired together, as one stack. */
export interface Stack {
  idp: MockIdp;
  gateway: Gateway;
  proxy: Proxy;
  stop(): Promise<void>;
}

/**
 * Two same-site hosts for the app-origin handoff (#3536): the console and the
 * app origin (`[security.console] app-origin`). Under `example.com`, a
 * registrable domain, so the browser treats them as one site; `*.localhost`
 * would not do, as `localhost` is no registry and each host is its own site.
 */
export const CONSOLE_HOST = "console.example.com";
export const APP_HOST = "apps.example.com";

/** Chromium flags resolving the e2e hosts to loopback (no DNS, no hosts file). */
export const hostResolverArgs = [
  `--host-resolver-rules=MAP ${CONSOLE_HOST} 127.0.0.1, MAP ${APP_HOST} 127.0.0.1`,
];

/** Options of {@link startStack}. */
export interface StackOptions {
  /**
   * Serve the console at {@link CONSOLE_HOST} and embedded app UIs from the
   * separate {@link APP_HOST} origin, instead of one `localhost` origin.
   */
  appOrigin?: boolean;
}

/**
 * Boots the IdP, then a gateway whose console-login redirect URI points at the
 * proxy's public origin, then the proxy. `env` goes to the gateway;
 * `providers` is its `[security] providers` chain.
 */
export async function startStack(
  env: Record<string, string> = {},
  providers: string[] = ["oidc"],
  opts: StackOptions = {},
): Promise<Stack> {
  const idp = await MockIdp.start();
  const proxyPort = await freePort();
  const hosts = opts.appOrigin ? [CONSOLE_HOST, APP_HOST] : ["localhost"];
  const origin = `https://${hosts[0]}:${proxyPort}`;
  const consoleSection = opts.appOrigin
    ? `[security.console]\napp-origin = "https://${APP_HOST}:${proxyPort}"\nconsole-origin = "${origin}"\n\n`
    : "";
  const toml = `[security]\nproviders = ${JSON.stringify(providers)}\n\n${consoleSection}${idp.toml(`${origin}/console/auth/oidc/callback`)}`;
  // A failed boot must not leak what already started (the IdP, the gateway
  // process and its temp dir): stop it before rethrowing.
  let gateway: Gateway | undefined;
  let proxy: Proxy;
  try {
    gateway = await Gateway.boot(toml, env);
    proxy = await Proxy.start(gateway.port, proxyPort, hosts);
  } catch (err) {
    await gateway?.stop().catch(() => {});
    await idp.stop().catch(() => {});
    throw err;
  }
  return {
    idp,
    gateway,
    proxy,
    async stop() {
      await proxy.stop();
      await gateway.stop();
      await idp.stop();
    },
  };
}
