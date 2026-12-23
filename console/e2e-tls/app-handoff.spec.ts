// The app-origin iframe handoff in a real browser, over TLS (#3536).
//
// `[security.console] app-origin` serves embedded app UIs from a host other
// than the console's, and hands the signed-in user over in three browser
// steps (console → app origin `begin` → console → app origin `redeem`; see
// `server/crates/nano-server-net/src/security/app_origin.rs`). The Rust tests
// drive those steps with hand-built cookies and headers. Here Chromium does it,
// inside an iframe of a console page, across two same-site HTTPS hosts behind
// Caddy, so the browser itself decides whether the `__Host-` app cookie set in
// a third-party-looking frame is stored, and whether it is sent again.
//
// What this pins:
// - the first handoff stores `__Host-nano_app` on the app host only (Secure,
//   HttpOnly, host-only), never on the console host, and the frame lands on
//   the app authenticated;
// - the cookie survives: a second handoff in a new iframe presents it, keeps
//   the same value, and still lands authenticated;
// - two first-time handoffs started at once, before the browser holds any app
//   cookie, both land authenticated under one cookie (the server half is
//   `overlapping_first_time_handoffs_without_a_cookie_both_authenticate`);
// - a request the app frame makes to the console host's API carries the
//   console session cookie (the hosts are same-site, the cookie is Lax), and
//   the gateway refuses it (401), asserted on the network response the
//   gateway sent, not on a browser CORS error (#3648);
// - the app origin serves no API: `/v2` is 404 there, even from the
//   authenticated app frame (#3746);
// - signing out of the console revokes the frame's app session (#3746);
// - a bookmarked hash-routed deep link (`/console/app-view/<app>/#/route`)
//   keeps its fragment through the handoff (#3746).

import {
  expect,
  test,
  type BrowserContext,
  type Frame,
  type Page,
} from "@playwright/test";

import {
  APP_HOST,
  CONSOLE_HOST,
  hostResolverArgs,
  startStack,
  type Stack,
} from "./harness";

const APP_COOKIE = "__Host-nano_app";
const BOOT_COOKIE = "__Host-nano_app_boot";

test.use({ launchOptions: { args: hostResolverArgs } });

async function signIn(page: Page, stack: Stack) {
  const origin = stack.proxy.originOf(CONSOLE_HOST);
  await page.goto(`${origin}/console/instances`);
  await page.getByRole("link", { name: "Sign in with e2e" }).click();
  await page.locator("#approve").click();
  await page.waitForURL(`${origin}/console/instances`);
}

/**
 * Opens app `name` in a new iframe of the console page, as the console SPA
 * does (a console-origin link into the handoff), and waits until the frame is
 * on the app origin's app-view path.
 */
async function openApp(
  page: Page,
  stack: Stack,
  name: string,
  id: string,
): Promise<Frame> {
  await page.evaluate(
    ({ name, id }) => {
      const f = document.createElement("iframe");
      f.id = id;
      f.src = `/console/auth/app-handoff/${name}`;
      document.body.appendChild(f);
    },
    { name, id },
  );
  const landed = `${stack.proxy.originOf(APP_HOST)}/console/app-view/${name}/`;
  const handle = await page.waitForSelector(`#${id}`);
  const frame = await handle.contentFrame();
  if (!frame) throw new Error(`iframe ${id} has no frame`);
  await expect.poll(() => frame.url(), { timeout: 20_000 }).toBe(landed);
  return frame;
}

/** A `GET` from inside the app frame, with the frame's own cookies. */
async function frameGet(
  frame: Frame,
  path: string,
): Promise<{ status: number; body: string }> {
  return frame.evaluate(async (path) => {
    const r = await fetch(path, { credentials: "same-origin" });
    return { status: r.status, body: await r.text() };
  }, path);
}

/**
 * Past the app-session gate: no app runs behind the proxy, so an
 * authenticated request reaches it and gets its "not running" answer, while
 * an unauthenticated one is refused before it (401).
 */
const PAST_THE_GATE = { status: 503, body: "app is not running" };

async function appCookie(context: BrowserContext, stack: Stack) {
  return (await context.cookies(stack.proxy.originOf(APP_HOST))).find(
    (c) => c.name === APP_COOKIE,
  );
}

test.describe("app-origin iframe handoff across two same-site HTTPS hosts", () => {
  let stack: Stack;
  test.beforeAll(async () => {
    // The browser is a remote peer of the gateway (behind the proxy, which is
    // not listed as trusted), as in a real deployment.
    stack = await startStack({ NANOBPM_CONSOLE_REMOTE: "on" }, ["oidc"], {
      appOrigin: true,
    });
  });
  test.afterAll(async () => {
    await stack?.stop();
  });

  test("the app cookie is stored host-only on the app host and survives a second handoff", async ({
    page,
    context,
  }) => {
    await signIn(page, stack);
    expect(await appCookie(context, stack)).toBeUndefined();

    const first = await openApp(page, stack, "acme", "app1");
    const cookie = await appCookie(context, stack);
    // `__Host-` is stored only when Secure, Path=/ and host-only: its presence
    // proves the browser accepted it from inside the frame.
    expect(cookie).toMatchObject({
      secure: true,
      httpOnly: true,
      sameSite: "Lax",
      path: "/",
      domain: APP_HOST,
    });
    // Never on the console host, and never readable by app script.
    const consoleCookies = await context.cookies(
      stack.proxy.originOf(CONSOLE_HOST),
    );
    expect(consoleCookies.map((c) => c.name)).not.toContain(APP_COOKIE);
    expect(await first.evaluate(() => document.cookie)).not.toContain(
      APP_COOKIE,
    );
    // The frame is authenticated to the app.
    expect(await frameGet(first, "/console/app-view/acme/probe")).toEqual(
      PAST_THE_GATE,
    );

    // A second handoff in a fresh iframe: `begin` sees the stored cookie,
    // reuses it (no new credential), and the app stays reachable.
    const second = await openApp(page, stack, "acme", "app2");
    expect((await appCookie(context, stack))?.value).toBe(cookie?.value);
    expect(await frameGet(second, "/console/app-view/acme/probe")).toEqual(
      PAST_THE_GATE,
    );

    // Without the cookie the same request is refused: the answer above is the
    // cookie's doing, not an open route.
    await context.clearCookies({ name: APP_COOKIE });
    expect(
      (await frameGet(second, "/console/app-view/acme/probe")).status,
    ).toBe(401);
  });

  test("two first-time handoffs started at once both land under one cookie", async ({
    page,
    context,
  }) => {
    await signIn(page, stack);
    expect(await appCookie(context, stack)).toBeUndefined();
    expect(
      (await context.cookies(stack.proxy.originOf(APP_HOST))).map(
        (c) => c.name,
      ),
    ).not.toContain(BOOT_COOKIE);

    const [a, b] = await Promise.all([
      openApp(page, stack, "acme", "appA"),
      openApp(page, stack, "other", "appB"),
    ]);
    const cookies = (
      await context.cookies(stack.proxy.originOf(APP_HOST))
    ).filter((c) => c.name === APP_COOKIE);
    expect(cookies).toHaveLength(1);
    for (const [frame, name] of [
      [a, "acme"],
      [b, "other"],
    ] as const) {
      expect(
        await frameGet(frame, `/console/app-view/${name}/probe`),
        name,
      ).toEqual(PAST_THE_GATE);
    }
  });

  test("the gateway refuses console-session API requests the app frame makes", async ({
    page,
  }) => {
    await signIn(page, stack);
    const consoleOrigin = stack.proxy.originOf(CONSOLE_HOST);
    const me = `${consoleOrigin}/v2/authentication/me`;
    const search = `${consoleOrigin}/v2/process-instances/search`;
    // Control: the console page itself is signed in.
    const own = await page.evaluate(
      async (url) => (await fetch(url, { credentials: "include" })).status,
      me,
    );
    expect(own).toBe(200);

    const frame = await openApp(page, stack, "acme", "appX");
    // The headers Chromium actually put on the wire, from the DevTools
    // protocol. Playwright's `request.allHeaders()` falls back to the
    // renderer's provisional headers for these no-cors requests from the app
    // frame, which never include `Cookie` or `Sec-Fetch-*` (the network stack
    // adds them), so read `requestWillBeSentExtraInfo` directly. The app frame
    // is same-site, so it shares the page's session.
    const cdp = await page.context().newCDPSession(page);
    const sentTo = new Map<string, string>();
    const wire = new Map<string, Record<string, string>>();
    cdp.on("Network.requestWillBeSent", (e) => {
      sentTo.set(e.requestId, `${e.request.method} ${e.request.url}`);
    });
    cdp.on("Network.requestWillBeSentExtraInfo", (e) => {
      wire.set(e.requestId, e.headers as Record<string, string>);
    });
    await cdp.send("Network.enable");
    const wireHeaders = (method: string, url: string) => {
      for (const [id, key] of sentTo) {
        if (key === `${method} ${url}` && wire.has(id)) return wire.get(id);
      }
      return undefined;
    };
    // The frame's requests are cross-origin, so its script cannot read the
    // answers (CORS); read the response the gateway actually sent from the
    // network instead. Each request carries the console session cookie, so a
    // refusal here is the gateway's provenance check, not a missing cookie.
    for (const [url, method] of [
      [me, "GET"],
      [search, "POST"],
    ] as const) {
      const sent = page.waitForResponse(
        (r) =>
          r.url() === url &&
          r.request().method() === method &&
          r.frame() === frame,
      );
      await frame.evaluate(
        async ({ url, method }) => {
          // `no-cors` keeps a POST simple (no preflight), so it reaches the gateway.
          await fetch(url, {
            method,
            mode: "no-cors",
            credentials: "include",
            ...(method === "POST"
              ? { body: "{}", headers: { "Content-Type": "text/plain" } }
              : {}),
          }).catch(() => undefined);
        },
        { url, method },
      );
      const r = await sent;
      expect(r.status(), `${method} ${url}`).toBe(401);
      await expect
        .poll(() => wireHeaders(method, url), {
          message: `${method} ${url} wire headers`,
        })
        .toBeDefined();
      const headers = wireHeaders(method, url) ?? {};
      expect(
        headers["cookie"],
        `${method} ${url} carries the console session`,
      ).toContain("__Host-nano_session");
      // Chromium marks it as coming from the sibling app host.
      expect(headers["sec-fetch-site"], `${method} ${url}`).toBe("same-site");
    }
    await cdp.detach();
    // The refusal is per request: the console page is still signed in.
    expect(
      await page.evaluate(
        async (url) => (await fetch(url, { credentials: "include" })).status,
        me,
      ),
    ).toBe(200);
  });
  test("the app origin serves no API, even to the authenticated frame", async ({
    page,
  }) => {
    await signIn(page, stack);
    const frame = await openApp(page, stack, "acme", "appApi");
    expect(await frameGet(frame, "/console/app-view/acme/probe")).toEqual(
      PAST_THE_GATE,
    );
    for (const path of ["/v2/authentication/me", "/v2/topology"]) {
      expect((await frameGet(frame, path)).status, path).toBe(404);
    }
  });

  test("signing out of the console revokes the app frame's access", async ({
    page,
  }) => {
    await signIn(page, stack);
    const frame = await openApp(page, stack, "acme", "appOut");
    expect(await frameGet(frame, "/console/app-view/acme/probe")).toEqual(
      PAST_THE_GATE,
    );
    const status = await page.evaluate(async () => {
      const r = await fetch("/console/auth/logout", {
        method: "POST",
        headers: { Accept: "application/json" },
      });
      return r.status;
    });
    expect(status).toBe(204);
    // The app cookie is still held by the browser; the gateway no longer
    // honours it, because the console session it was issued from is gone.
    expect((await frameGet(frame, "/console/app-view/acme/probe")).status).toBe(
      401,
    );
  });

  test("a bookmarked hash-routed deep link keeps its fragment through the handoff", async ({
    page,
  }) => {
    await signIn(page, stack);
    const consoleOrigin = stack.proxy.originOf(CONSOLE_HOST);
    const appOrigin = stack.proxy.originOf(APP_HOST);
    await page.evaluate((src) => {
      const f = document.createElement("iframe");
      f.id = "appDeep";
      f.src = src;
      document.body.appendChild(f);
    }, `${consoleOrigin}/console/app-view/acme/#/orders/42`);
    const handle = await page.waitForSelector("#appDeep");
    const frame = await handle.contentFrame();
    if (!frame) throw new Error("iframe appDeep has no frame");
    await expect
      .poll(() => frame.url(), { timeout: 20_000 })
      .toBe(`${appOrigin}/console/app-view/acme/#/orders/42`);
    expect(await frameGet(frame, "/console/app-view/acme/probe")).toEqual(
      PAST_THE_GATE,
    );
  });
});
