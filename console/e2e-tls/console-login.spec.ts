// Console login in a real browser, over TLS, behind a reverse proxy (#2855).
//
// The integration tests of #2706 (server/tests/security_console_login.rs)
// inject cookies and browser headers by hand. This suite lets Chromium do it:
// it stores (or refuses) the `__Host-`/`Secure` cookies, applies SameSite to
// the cross-site hops, and stamps `Sec-Fetch-*`/`Origin` itself. The console
// is served by Caddy at `https://localhost:<port>` (TLS terminated by Caddy's
// internal CA) in front of the real gateway; the OIDC provider is a separate
// site at `http://127.0.0.1:<port>`.

import { expect, test, type BrowserContext, type Page } from "@playwright/test";

import { startStack, type Stack } from "./harness";

const SESSION = "__Host-nano_session";
const BINDING = "__Host-nano_login";

/** From the console, through the login page and the IdP, back to the console. */
async function signIn(page: Page, stack: Stack, path = "/console/instances") {
  await page.goto(`${stack.proxy.origin}${path}`);
  await expect(page).toHaveURL(/\/console\/auth\/login\?return=/);
  await page.getByRole("link", { name: "Sign in with e2e" }).click();
  await expect(page).toHaveURL(new RegExp(`^${stack.idp.issuer}/authorize`));
  await page.locator("#approve").click();
  await page.waitForURL(`${stack.proxy.origin}${path}`);
}

async function cookie(context: BrowserContext, origin: string, name: string) {
  return (await context.cookies(origin)).find((c) => c.name === name);
}

/** `GET` as the page itself (same-origin fetch, the browser's own cookies). */
async function pageFetch(page: Page, path: string, init: { headers?: Record<string, string> } = {}) {
  return page.evaluate(
    async ({ path, init }) => {
      const r = await fetch(path, { credentials: "same-origin", ...init });
      return { status: r.status, body: await r.text() };
    },
    { path, init },
  );
}

test.describe("console login behind a TLS-terminating proxy", () => {
  let stack: Stack;
  test.beforeAll(async () => {
    stack = await startStack();
  });
  test.afterAll(async () => {
    await stack?.stop();
  });

  test("sets __Host-/Secure/HttpOnly/SameSite=Lax cookies the browser accepts and sends", async ({ page, context }) => {
    await page.goto(`${stack.proxy.origin}/console/instances`);
    await page.getByRole("link", { name: "Sign in with e2e" }).click();
    // On the IdP's page: the browser has stored the state-binding cookie. A
    // `__Host-` cookie is only stored when it is Secure, Path=/ and has no
    // Domain, so its presence proves those attributes were accepted.
    await expect(page).toHaveURL(new RegExp(`^${stack.idp.issuer}/authorize`));
    const binding = await cookie(context, stack.proxy.origin, BINDING);
    expect(binding).toMatchObject({ secure: true, httpOnly: true, sameSite: "Lax", path: "/", domain: "localhost" });

    // The return to the callback is a cross-site navigation: SameSite=Lax
    // still sends the binding cookie, so the login completes.
    await page.locator("#approve").click();
    await page.waitForURL(`${stack.proxy.origin}/console/instances`);

    const session = await cookie(context, stack.proxy.origin, SESSION);
    expect(session).toMatchObject({ secure: true, httpOnly: true, sameSite: "Lax", path: "/", domain: "localhost" });
    expect(session?.expires ?? -1).toBeGreaterThan(Date.now() / 1000);
    // The callback cleared the one-shot binding cookie.
    expect(await cookie(context, stack.proxy.origin, BINDING)).toBeUndefined();
    // HttpOnly is honoured: page script never sees the session id.
    expect(await page.evaluate(() => document.cookie)).not.toContain(SESSION);

    // The browser sends the cookie on same-origin requests: the user's own
    // principal, not the console's.
    const me = await pageFetch(page, "/v2/authentication/me");
    expect(me.status).toBe(200);
    expect(JSON.parse(me.body).username).toContain("alice");

    // Sign out ends it on the server and clears the cookie in the browser.
    const out = await page.evaluate(async () => {
      const r = await fetch("/console/auth/logout", { method: "POST", headers: { accept: "application/json" } });
      return r.status;
    });
    expect(out).toBe(204);
    expect(await cookie(context, stack.proxy.origin, SESSION)).toBeUndefined();
    expect((await pageFetch(page, "/v2/authentication/me")).status).toBe(401);
  });

  test("SameSite=Lax keeps the session off a cross-site POST (logout CSRF)", async ({ page, context }) => {
    await signIn(page, stack);
    expect((await pageFetch(page, "/v2/authentication/me")).status).toBe(200);

    // A page on another site (the IdP's origin) auto-submits a form POST to
    // the console's logout. The browser withholds the Lax cookie and stamps
    // `Sec-Fetch-Site: cross-site`; the gateway refuses the POST (403), so the
    // session survives.
    const attacker = await context.newPage();
    await attacker.goto(`${stack.idp.issuer}/nothing-here`);
    const logoutUrl = `${stack.proxy.origin}/console/auth/logout`;
    const [r] = await Promise.all([
      attacker.waitForResponse((resp) => resp.url() === logoutUrl),
      attacker.evaluate((action) => {
        const f = document.createElement("form");
        f.method = "POST";
        f.action = action;
        document.body.appendChild(f);
        f.submit();
      }, logoutUrl),
    ]);
    expect(r.status()).toBe(403);
    // The 403 alone does not prove the browser withheld the cookie: assert
    // the cross-site logout request Chromium actually sent had no session.
    const sent = (await r.request().allHeaders())["cookie"] ?? "";
    expect(sent.split(";").map((c) => c.trim().split("=")[0])).not.toContain(SESSION);
    // Let the attacker's navigation finish, and keep its page open: closing it
    // while the cross-site navigation was still committing left the next
    // context.cookies() call hanging until the test timed out.
    await attacker.waitForURL(logoutUrl, { waitUntil: "load" });

    expect(await cookie(context, stack.proxy.origin, SESSION)).toBeDefined();
    expect((await pageFetch(page, "/v2/authentication/me")).status).toBe(200);
  });

  test("the callback rejects a forged state", async ({ page, context }) => {
    await page.goto(`${stack.proxy.origin}/console/auth/login`);
    const r = await page.goto(`${stack.proxy.origin}/console/auth/oidc/callback?code=forged&state=forged`);
    expect(r?.status()).toBe(400);
    await expect(page.getByText("The sign-in expired or was already used")).toBeVisible();
    expect(await cookie(context, stack.proxy.origin, SESSION)).toBeUndefined();
  });

  test("the callback rejects a login finished in another browser (provenance), and the state is single use", async ({
    page,
    context,
    browser,
  }) => {
    // Browser A starts the login and reaches the IdP.
    await page.goto(`${stack.proxy.origin}/console/auth/login`);
    await page.getByRole("link", { name: "Sign in with e2e" }).click();
    await expect(page).toHaveURL(new RegExp(`^${stack.idp.issuer}/authorize`));
    const callback = await page.locator("#approve").getAttribute("href");
    expect(callback).toBeTruthy();

    // Browser B (another cookie jar: no binding cookie) replays A's callback,
    // with A's valid code and state. Refused, and no session is minted.
    const other = await browser.newContext({ ignoreHTTPSErrors: true });
    const b = await other.newPage();
    const r = await b.goto(callback as string);
    expect(r?.status()).toBe(400);
    await expect(b.getByText("The sign-in was started in another browser")).toBeVisible();
    expect(await cookie(other, stack.proxy.origin, SESSION)).toBeUndefined();
    await other.close();

    // The replay consumed the state: A can no longer use it either.
    await page.locator("#approve").click();
    await expect(page.getByText("The sign-in expired or was already used")).toBeVisible();
    expect(await cookie(context, stack.proxy.origin, SESSION)).toBeUndefined();
  });

  test("an expired session sends the browser back to the login page, keeping where it was", async ({ page }) => {
    stack.idp.idTokenTtl = 10;
    try {
      await signIn(page, stack);
    } finally {
      stack.idp.idTokenTtl = 300;
    }
    expect((await pageFetch(page, "/v2/authentication/me")).status).toBe(200);
    // The session ends with the ID token.
    await expect
      .poll(async () => (await pageFetch(page, "/v2/authentication/me")).status, { timeout: 25_000 })
      .toBe(401);
    await page.goto(`${stack.proxy.origin}/console/instances?x=1`);
    await expect(page).toHaveURL(`${stack.proxy.origin}/console/auth/login?return=/console/instances%3Fx%3D1`);
  });
});

test.describe("trusted-proxy headers", () => {
  // `local` in /console/api/config/terminal is the console's local-operator
  // gate (request_is_loopback): forwarding headers are judged only when the
  // socket peer is listed in NANOBPM_TRUSTED_PROXIES.
  const local = async (page: Page) => JSON.parse((await pageFetch(page, "/console/api/config/terminal")).body).local;

  test("are ignored when NANOBPM_TRUSTED_PROXIES is unset", async ({ page, request }) => {
    const stack = await startStack({}, ["loopback", "oidc"]);
    try {
      await signIn(page, stack);
      // Through Caddy (X-Forwarded-For: 127.0.0.1, X-Forwarded-Host: localhost)
      // from an untrusted peer: the request is proxied, so never local, and
      // the local-operator console API refuses it, naming the setting.
      const proxied = await pageFetch(page, "/console/api/config/terminal");
      expect(proxied.status).toBe(403);
      expect(proxied.body).toContain("NANOBPM_TRUSTED_PROXIES");

      // Direct to the gateway from a loopback peer: the loopback exemption
      // admits it, and it is local...
      const direct = await request.get(`${stack.gateway.direct}/console/api/config/terminal`);
      expect(direct.status()).toBe(200);
      expect((await direct.json()).local).toBe(true);
      // ...but a forged forwarding header from that untrusted peer only ever
      // makes it less privileged: the exemption no longer applies.
      // Each header alone must strip it (mirrors FORWARDING_HEADERS in
      // server/crates/nano-server-net/src/remote_auth.rs).
      for (const [name, value] of [
        ["forwarded", "for=127.0.0.1"],
        ["x-forwarded-for", "127.0.0.1"],
        ["x-forwarded-host", "localhost"],
        ["x-forwarded-proto", "https"],
        ["x-forwarded-port", "443"],
        ["x-forwarded-server", "localhost"],
        ["x-real-ip", "127.0.0.1"],
      ]) {
        const forged = await request.get(`${stack.gateway.direct}/console/api/config/terminal`, {
          headers: { [name]: value },
        });
        expect(forged.status(), `forged ${name}`).toBe(401);
      }
    } finally {
      await stack.stop();
    }
  });

  test("are honoured from a peer listed in NANOBPM_TRUSTED_PROXIES", async ({ page }) => {
    const stack = await startStack({ NANOBPM_TRUSTED_PROXIES: "127.0.0.1" }, ["loopback", "oidc"]);
    try {
      // Trust never turns a proxied request into a credential-free loopback
      // one: the browser still has to sign in.
      await page.goto(`${stack.proxy.origin}/console/instances`);
      await expect(page).toHaveURL(/\/console\/auth\/login\?return=/);
      await signIn(page, stack);
      // Caddy is the trusted peer and reports a loopback client and host.
      expect(await local(page)).toBe(true);
    } finally {
      await stack.stop();
    }
  });
});
