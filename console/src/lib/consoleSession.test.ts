import { afterEach, describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import {
  checkSessionOnFrameLoad,
  consoleFetch,
  fetchCurrentUser,
  fetchLoginConfig,
  initConsoleSession,
  loadConsoleSession,
  loadLoginConfig,
  loginUrl,
  logout,
  redirectToLoginOn401,
  resetConsoleSessionForTests,
  setLoginEnabled,
  userLabel,
} from "./consoleSession";

const json = (status: number, body: unknown) =>
  Promise.resolve(
    new Response(JSON.stringify(body), {
      status,
      headers: { "content-type": "application/json" },
    }),
  );

const loc = (pathname = "/console/instances", search = "?x=1") => ({
  pathname,
  search,
  hash: "",
  assign: mock.fn((_url: string) => {}),
});

afterEach(() => resetConsoleSessionForTests());

describe("console session (#2706)", () => {
  it("is off when the gateway has no login routes", async () => {
    assert.equal(
      await fetchLoginConfig(() => json(200, { loginEnabled: false })),
      null,
    );
    assert.equal(
      await fetchLoginConfig(() => Promise.reject(new Error("x"))),
      null,
    );
    const cfg = await fetchLoginConfig(() =>
      json(200, { loginEnabled: true, basic: true, oidc: null }),
    );
    assert.equal(cfg?.basic, true);
  });

  it("reads the signed-in user from /v2/authentication/me", async () => {
    const me = await fetchCurrentUser(() =>
      json(200, {
        username: "oidc:idp:alice",
        displayName: "Alice",
        email: null,
        canLogout: true,
        isAnonymous: false,
      }),
    );
    assert.equal(userLabel(me), "Alice");
    assert.equal(me?.canLogout, true);
    assert.equal(userLabel({ ...me!, displayName: null }), "oidc:idp:alice");
    assert.equal(userLabel({ ...me!, isAnonymous: true }), null);
    assert.equal(await fetchCurrentUser(() => json(401, {})), null);
  });

  it("falls back to the session endpoint where /v2 is absent (standalone)", async () => {
    const fetcher = mock.fn((url: string) =>
      url === "/console/auth/session"
        ? json(200, { username: "alice", canLogout: true })
        : json(404, {}),
    );
    const me = await fetchCurrentUser(fetcher);
    assert.equal(userLabel(me), "alice");
    assert.equal(me?.canLogout, true);
    assert.deepEqual(
      fetcher.mock.calls.map((c) => c.arguments[0]),
      ["/v2/authentication/me", "/console/auth/session"],
    );
  });

  it("init turns the 401 redirect on once, without any user chrome", async () => {
    const fetcher = mock.fn(() =>
      json(200, { loginEnabled: true, basic: true, oidc: null }),
    );
    await initConsoleSession(fetcher);
    await initConsoleSession(fetcher);
    assert.equal(fetcher.mock.callCount(), 1, "memoized");
    assert.equal(redirectToLoginOn401(401, loc()), true);
  });

  it("does not memoize a transient config failure", async () => {
    let n = 0;
    const fetcher = mock.fn(() => {
      n += 1;
      return n === 1
        ? json(503, {})
        : json(200, {
            loginEnabled: true,
            basic: true,
            oidc: null,
            appOrigin: "https://apps.example.com",
          });
    });
    await assert.rejects(loadConsoleSession(fetcher));
    const cfg = await loadConsoleSession(fetcher);
    assert.equal(cfg?.appOrigin, "https://apps.example.com");
    assert.equal(fetcher.mock.callCount(), 2, "retried after the failure");
  });

  it("retries a rate-limited config read instead of caching login-off", async () => {
    let n = 0;
    const fetcher = mock.fn(() => {
      n += 1;
      return n === 1
        ? json(429, {})
        : json(200, {
            loginEnabled: true,
            basic: true,
            oidc: null,
            appOrigin: "https://apps.example.com",
          });
    });
    await assert.rejects(loadConsoleSession(fetcher));
    const cfg = await loadConsoleSession(fetcher);
    assert.equal(cfg?.appOrigin, "https://apps.example.com");
  });

  it("retries an HTML page (a proxy's maintenance page) instead of caching login-off", async () => {
    let n = 0;
    const fetcher = mock.fn(() => {
      n += 1;
      return n === 1
        ? Promise.resolve(
            new Response("<!doctype html><html></html>", {
              status: 200,
              headers: { "content-type": "text/html; charset=utf-8" },
            }),
          )
        : json(200, {
            loginEnabled: true,
            basic: true,
            oidc: null,
            appOrigin: "https://apps.example.com",
          });
    });
    await assert.rejects(loadConsoleSession(fetcher));
    const cfg = await loadConsoleSession(fetcher);
    assert.equal(cfg?.appOrigin, "https://apps.example.com");
  });

  it("retries a JSON body without a boolean loginEnabled", async () => {
    for (const bad of [{}, { loginEnabled: "yes" }, null]) {
      resetConsoleSessionForTests();
      let n = 0;
      const fetcher = mock.fn(() => {
        n += 1;
        return n === 1
          ? json(200, bad)
          : json(200, {
              loginEnabled: true,
              basic: true,
              oidc: null,
              appOrigin: "https://apps.example.com",
            });
      });
      await assert.rejects(loadConsoleSession(fetcher), JSON.stringify(bad));
      const cfg = await loadConsoleSession(fetcher);
      assert.equal(cfg?.appOrigin, "https://apps.example.com");
    }
    assert.equal(
      await loadLoginConfig(() => json(200, { loginEnabled: false })),
      null,
    );
    // #2854: a 404 (e.g. a proxy in front of the gateway) is a failed read the
    // caller retries, never "login disabled"; the gateway says so explicitly.
    await assert.rejects(
      loadLoginConfig(() => json(404, {})),
      /HTTP 404/,
    );
  });

  it("a config read that stalls (headers sent, body never ends) times out", async () => {
    const stalled = () =>
      Promise.resolve(
        new Response(new ReadableStream({ start() {} }), {
          status: 200,
          headers: { "content-type": "application/json" },
        }),
      );
    await assert.rejects(loadLoginConfig(stalled, 20), /timed out/);
    const hung = () => new Promise<Response>(() => {});
    await assert.rejects(loadLoginConfig(hung, 20), /timed out/);
  });

  it("init resolves null on a network error", async () => {
    assert.equal(
      await initConsoleSession(() => Promise.reject(new Error("offline"))),
      null,
    );
  });

  it("init leaves the redirect off without console login", async () => {
    await initConsoleSession(() => json(404, {}));
    assert.equal(redirectToLoginOn401(401, loc()), false);
  });

  it("keeps the login return target on the console", () => {
    assert.equal(
      loginUrl("/console/instances?x=1"),
      "/console/auth/login?return=%2Fconsole%2Finstances%3Fx%3D1",
    );
    assert.equal(loginUrl("/v2/x"), "/console/auth/login?return=%2Fconsole%2F");
    assert.equal(
      loginUrl("/console/auth/logout"),
      "/console/auth/login?return=%2Fconsole%2F",
    );
  });

  it("sends the browser to the login page on a 401 only when login is on", () => {
    const l = loc();
    assert.equal(redirectToLoginOn401(401, l), false);
    setLoginEnabled(true);
    assert.equal(redirectToLoginOn401(500, l), false);
    assert.equal(redirectToLoginOn401(401, l), true);
    assert.deepEqual(l.assign.mock.calls.at(-1)?.arguments, [
      "/console/auth/login?return=%2Fconsole%2Finstances%3Fx%3D1",
    ]);
    assert.equal(redirectToLoginOn401(401, l), false);
    assert.equal(l.assign.mock.callCount(), 1);
  });

  it("logs out with a POST, then shows the login page", async () => {
    const fetcher = mock.fn((_url: string, _init?: RequestInit) =>
      Promise.resolve(new Response(null, { status: 204 })),
    );
    const l = loc();
    await logout(fetcher, l);
    const [url, init] = fetcher.mock.calls[0]!.arguments;
    assert.equal(url, "/console/auth/logout");
    assert.equal(init?.method, "POST");
    assert.deepEqual(l.assign.mock.calls.at(-1)?.arguments, [
      "/console/auth/login",
    ]);
  });

  it("stays on the page when the logout fails, so the user can retry", async () => {
    for (const fetcher of [
      () => Promise.resolve(new Response(null, { status: 503 })),
      () => Promise.reject(new TypeError("network down")),
    ]) {
      const l = loc();
      await assert.rejects(logout(fetcher, l));
      assert.equal(l.assign.mock.callCount(), 0);
    }
    // No session left to end: the login page is the right place.
    const l = loc();
    await logout(() => Promise.resolve(new Response(null, { status: 401 })), l);
    assert.equal(l.assign.mock.callCount(), 1);
  });

  it("handwritten API calls return to login on a 401 too", async () => {
    const l = loc();
    const g = globalThis as { window?: unknown; fetch: typeof fetch };
    const savedWindow = g.window;
    const savedFetch = g.fetch;
    g.window = { location: l };
    try {
      g.fetch = (() =>
        Promise.resolve(new Response(null, { status: 401 }))) as typeof fetch;
      // Login off: the 401 is just an error for the caller.
      assert.equal((await consoleFetch("/console/api/fs/browse")).status, 401);
      assert.equal(l.assign.mock.callCount(), 0);
      setLoginEnabled(true);
      g.fetch = (() =>
        Promise.resolve(new Response(null, { status: 200 }))) as typeof fetch;
      await consoleFetch("/console/api/config/terminal");
      assert.equal(l.assign.mock.callCount(), 0, "a success does not redirect");
      g.fetch = (() =>
        Promise.resolve(new Response(null, { status: 401 }))) as typeof fetch;
      const r = await consoleFetch("/console/api/fs/browse");
      assert.equal(r.status, 401, "the response still reaches the caller");
      assert.deepEqual(l.assign.mock.calls.at(-1)?.arguments, [
        "/console/auth/login?return=%2Fconsole%2Finstances%3Fx%3D1",
      ]);
    } finally {
      g.window = savedWindow;
      g.fetch = savedFetch;
    }
  });
});

describe("expired console session (#2706)", () => {
  it("a generated-client 401 sends the browser to login with the return path", async () => {
    const { installApiErrorInterceptor } = await import("./apiError");
    let handler:
      ((error: unknown, response: Response | undefined) => unknown) | undefined;
    const client = {
      interceptors: { error: { use: (fn: typeof handler) => (handler = fn) } },
    };
    installApiErrorInterceptor(client);
    const l = loc("/console/instances/42", "?tab=vars");
    l.hash = "#top";
    const g = globalThis as { window?: unknown };
    const savedWindow = g.window;
    g.window = { location: l };
    try {
      await initConsoleSession(() =>
        json(200, { loginEnabled: true, basic: false, oidc: "idp" }),
      );
      // The session expired: the next API call comes back 401.
      const expired = new Response(null, { status: 401 });
      handler!({ status: 401 }, expired);
      assert.deepEqual(l.assign.mock.calls.at(-1)?.arguments, [
        "/console/auth/login?return=%2Fconsole%2Finstances%2F42%3Ftab%3Dvars%23top",
      ]);
      // Concurrent failures of the same expiry redirect once, not per call.
      handler!({ status: 401 }, new Response(null, { status: 401 }));
      assert.equal(l.assign.mock.callCount(), 1);
    } finally {
      g.window = savedWindow;
    }
  });
});

describe("embedded app frame with an expired session (#3482)", () => {
  it("a 401 session check sends the top window to sign-in", async () => {
    setLoginEnabled(true);
    const l = loc("/console/app-view/acme", "");
    const fetcher = mock.fn((_u: string, _i?: RequestInit) =>
      Promise.resolve(new Response(null, { status: 401 })),
    );
    assert.equal(await checkSessionOnFrameLoad(fetcher, l), true);
    assert.equal(fetcher.mock.calls[0].arguments[0], "/console/auth/session");
    assert.deepEqual(l.assign.mock.calls.at(-1)?.arguments, [
      "/console/auth/login?return=%2Fconsole%2Fapp-view%2Facme",
    ]);
  });

  it("a live session, an outage or login off leaves the page alone", async () => {
    const l = loc("/console/app-view/acme", "");
    setLoginEnabled(true);
    assert.equal(
      await checkSessionOnFrameLoad(() => json(200, { username: "u" }), l),
      false,
    );
    assert.equal(
      await checkSessionOnFrameLoad(() => Promise.reject(new Error("x")), l),
      false,
    );
    setLoginEnabled(false);
    const fetcher = mock.fn(() =>
      Promise.resolve(new Response(null, { status: 401 })),
    );
    assert.equal(await checkSessionOnFrameLoad(fetcher, l), false);
    assert.equal(fetcher.mock.callCount(), 0);
    assert.equal(l.assign.mock.callCount(), 0);
  });
});
