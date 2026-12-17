// The `basic` provider in a real browser behind a TLS-terminating proxy
// (#2572, follow-up of https://github.com/nanobpm/nano-bpm/pull/2568).
//
// The gateway-level tests (server/tests/security_basic.rs) prove the decisions
// with synthetic headers over plain TCP. These prove the same policy holds for
// what a real browser actually sends (Sec-Fetch-Site, Origin, cookies, cached
// Basic credentials) through a real TLS hop:
//
// - the browser's cached Basic credentials work same-origin and are NOT
//   accepted when another site makes the browser send them (credentialed
//   fetch, auto-submitted form POST, WebSocket upgrade);
// - same-origin console use works (sign in, REST, Falcon WebSocket);
// - logout and a credential change in the users file take effect.

import { expect, test, type Browser, type BrowserContext } from "@playwright/test";

import { startStack, statusLineReader, type Seen, type Stack } from "./harness";

const ALICE = { username: "alice", password: "alice-password-1" };
const ALICE_NEW = "alice-password-2";

let stack: Stack;

test.describe.configure({ mode: "serial" });

test.beforeAll(async () => {
  stack = await startStack({ [ALICE.username]: ALICE.password });
});

test.afterAll(async () => {
  await stack?.stop();
});

/**
 * A browser holding alice's Basic credentials and attaching them to every
 * request it makes, whichever page made it: the worst case of a browser's
 * HTTP-auth cache, where another site gets the browser to send them. (The
 * gateway never lets a browser reach that state on its own: see the
 * "never prompts" test. This simulates a browser that got there anyway,
 * e.g. through an earlier challenge from a proxy in front of it.) Context-wide
 * extra headers reach navigations, subresources, form posts and WebSocket
 * handshakes alike.
 */
function withCachedBasic(browser: Browser, password: string): Promise<BrowserContext> {
  const token = Buffer.from(`${ALICE.username}:${password}`).toString("base64");
  return browser.newContext({ extraHTTPHeaders: { authorization: `Basic ${token}` } });
}

/** Waits for the proxy to see a request matching `pred`, and returns it. */
async function seenRequest(pred: (s: Seen) => boolean): Promise<Seen> {
  await expect.poll(() => stack.seen.some(pred), { timeout: 15_000 }).toBe(true);
  return stack.seen.filter(pred).at(-1)!;
}

const fromEvil = (s: Seen) => s.origin === stack.evilOrigin || s.secFetchSite === "cross-site";

test("the proxy hop makes requests remote: no credentials, no access", async ({ request }) => {
  // Guards the stack itself: if the loopback provider admitted the proxy's
  // connections, every refusal below would be untested.
  const res = await request.get(`${stack.origin}/v2/topology`);
  expect(res.status()).toBe(401);
});

test("a browser is never prompted for Basic credentials", async ({ browser }) => {
  // Browser 401s carry no Basic challenge, so the browser shows no Basic
  // dialog and never caches credentials from one; console pages redirect to
  // the login form instead.
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  const res = await page.goto(`${stack.origin}/v2/topology`);
  expect(res?.status()).toBe(401);
  expect((await res?.allHeaders())?.["www-authenticate"] ?? "").not.toMatch(/basic/i);
  await ctx.close();
});

test("cached Basic credentials work same-origin (navigation, fetch, WebSocket)", async ({ browser }) => {
  const ctx = await withCachedBasic(browser, ALICE.password);
  const page = await ctx.newPage();
  const nav = await page.goto(`${stack.origin}/v2/topology`);
  expect(nav?.status()).toBe(200);
  const status = await page.evaluate(async () => (await fetch("/v2/topology")).status);
  expect(status).toBe(200);
  const ws = await page.evaluate(
    () =>
      new Promise<string>((resolve) => {
        const s = new WebSocket(`wss://${location.host}/falcon`);
        s.onopen = () => resolve("open");
        s.onerror = () => resolve("error");
      }),
  );
  expect(ws).toBe("open");
  const upgrade = await seenRequest((s) => s.upgrade && s.origin === stack.origin);
  expect(upgrade.status).toBe(101);
  await ctx.close();
});

test("cached Basic credentials are not accepted for a cross-origin fetch", async ({ browser }) => {
  const ctx = await withCachedBasic(browser, ALICE.password);
  const page = await ctx.newPage();
  await page.goto(`${stack.evilOrigin}/fetch`);
  const hit = await seenRequest((s) => s.path === "/v2/topology" && !s.upgrade && fromEvil(s));
  // Non-vacuous: the browser really did send the cached credentials.
  expect(hit.hasAuthorization).toBe(true);
  expect(hit.status).toBe(401);
  await ctx.close();
});

test("a cross-site form POST carrying cached credentials is refused", async ({ browser }) => {
  const ctx = await withCachedBasic(browser, ALICE.password);
  const page = await ctx.newPage();
  await page.goto(`${stack.evilOrigin}/form`);
  const hit = await seenRequest((s) => s.method === "POST" && s.path === "/v2/process-instances");
  expect(hit.hasAuthorization).toBe(true);
  expect(hit.secFetchSite).toBe("cross-site");
  expect(hit.status).toBe(401);
  await ctx.close();
});

test("a cross-origin WebSocket upgrade carrying cached credentials is refused", async ({ browser }) => {
  const ctx = await withCachedBasic(browser, ALICE.password);
  const page = await ctx.newPage();
  await page.goto(`${stack.evilOrigin}/ws`);
  await expect(page).toHaveTitle("ws-error");
  const hit = await seenRequest((s) => s.upgrade && s.origin === stack.evilOrigin);
  expect(hit.hasAuthorization).toBe(true);
  expect(hit.status).toBe(401);
  await ctx.close();
});

test("same-origin console sign-in works, cross-site use of the session does not, logout ends it", async ({
  browser,
}) => {
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  // A signed-out browser is sent to the login page, not a Basic prompt.
  await page.goto(`${stack.origin}/console/`);
  await expect(page).toHaveURL(/\/console\/auth\/login/);
  await page.fill("#username", ALICE.username);
  await page.fill("#password", ALICE.password);
  await page.click("button[type=submit]");
  await expect(page).toHaveURL(`${stack.origin}/console/`);

  // Same-origin console use: REST and the Falcon WebSocket, on the session.
  expect(await page.evaluate(async () => (await fetch("/v2/topology")).status)).toBe(200);
  const ws = await page.evaluate(
    () =>
      new Promise<string>((resolve) => {
        const s = new WebSocket(`wss://${location.host}/falcon`);
        s.onopen = () => resolve("open");
        s.onerror = () => resolve("error");
      }),
  );
  expect(ws).toBe("open");

  // Another site cannot ride the session: form POST and WebSocket are refused.
  // Cross-site (127.0.0.1): SameSite=Lax already keeps the cookie off these.
  // Same-site, cross-origin (localhost on another port): the browser DOES send
  // the session cookie, so only the gateway's provenance check refuses it.
  for (const attacker of [stack.evilOrigin, stack.sameSiteOrigin]) {
    const sameSite = attacker === stack.sameSiteOrigin;
    const before = stack.seen.length;
    const evil = await ctx.newPage();
    await evil.goto(`${attacker}/form`);
    const post = await seenRequest(
      (s) => stack.seen.indexOf(s) >= before && s.method === "POST" && s.path === "/v2/process-instances",
    );
    if (sameSite) {
      // Non-vacuous: a real session credential reached the gateway.
      expect(post.hasSession).toBe(true);
      expect(post.secFetchSite).toBe("same-site");
    }
    expect(post.status).toBeGreaterThanOrEqual(401);
    expect(post.status).toBeLessThanOrEqual(403);
    await evil.goto(`${attacker}/ws`);
    await expect(evil).toHaveTitle("ws-error");
    // `ws-error` alone could be a transport fault: require the gateway's refusal.
    const wsHit = await seenRequest(
      (s) => stack.seen.indexOf(s) >= before && s.upgrade && s.origin === attacker,
    );
    if (sameSite) expect(wsHit.hasSession).toBe(true);
    expect(wsHit.status).toBeGreaterThanOrEqual(401);
    expect(wsHit.status).toBeLessThanOrEqual(403);
    await evil.close();
  }

  // Logout (same-origin POST) ends the session server-side, not just in the
  // browser: capture the cookie, log out, then replay it.
  const session = (await ctx.cookies(stack.origin)).find((c) => c.name === "__Host-nano_session");
  expect(session).toBeDefined();
  const out = await page.evaluate(
    async () => (await fetch("/console/auth/logout", { method: "POST" })).status,
  );
  expect(out).toBeLessThan(400);
  expect(await page.evaluate(async () => (await fetch("/v2/topology")).status)).toBe(401);
  await ctx.addCookies([session!]);
  expect((await ctx.cookies(stack.origin)).some((c) => c.name === "__Host-nano_session")).toBe(true);
  expect(await page.evaluate(async () => (await fetch("/v2/topology")).status)).toBe(401);
  await page.goto(`${stack.origin}/console/`);
  await expect(page).toHaveURL(/\/console\/auth\/login/);
  await ctx.close();
});

test("a credential change in the users file takes effect without a restart", async ({ browser }) => {
  const old = await withCachedBasic(browser, ALICE.password);
  const oldPage = await old.newPage();
  expect((await oldPage.goto(`${stack.origin}/v2/topology`))?.status()).toBe(200);

  stack.setUsers({ [ALICE.username]: ALICE_NEW });
  // The file is polled (default every 2 s): wait for the reload, bounded.
  await expect
    .poll(async () => (await oldPage.reload())?.status(), { timeout: 20_000, intervals: [500] })
    .toBe(401);

  const fresh = await withCachedBasic(browser, ALICE_NEW);
  const freshPage = await fresh.newPage();
  expect((await freshPage.goto(`${stack.origin}/v2/topology`))?.status()).toBe(200);

  // Removing the user revokes the new password too.
  stack.setUsers({ bob: "bob-password-1" });
  await expect
    .poll(async () => (await freshPage.reload())?.status(), { timeout: 20_000, intervals: [500] })
    .toBe(401);
  await old.close();
  await fresh.close();
});

test("the proxy parses an upgrade status line split across TCP chunks", () => {
  for (const [parts, want] of [
    [["HTTP/1.1 ", "101 Switching Protocols\r\n\r\n"], 101],
    [["HTTP/1.1 4", "01 Unauthorized\r", "\n\r\n"], 401],
    [["HTTP/1.1 101 Switching Protocols\r\n"], 101],
  ] as const) {
    const r = statusLineReader();
    let got: { status: number; buffered: Buffer } | undefined;
    for (const p of parts) {
      expect(got).toBeUndefined();
      got = r.push(Buffer.from(p, "latin1"));
    }
    expect(got?.status).toBe(want);
    expect(got?.buffered.toString("latin1")).toBe(parts.join(""));
  }
});
