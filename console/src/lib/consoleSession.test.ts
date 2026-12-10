import { afterEach, describe, it, mock } from "node:test";
import assert from "node:assert/strict";
import {
  fetchCurrentUser,
  fetchLoginConfig,
  loginUrl,
  logout,
  redirectToLoginOn401,
  resetConsoleSessionForTests,
  setLoginEnabled,
  userLabel,
} from "./consoleSession";

const json = (status: number, body: unknown) =>
  Promise.resolve(new Response(JSON.stringify(body), { status }));

const loc = (pathname = "/console/instances", search = "?x=1") => ({
  pathname,
  search,
  hash: "",
  assign: mock.fn((_url: string) => {}),
});

afterEach(() => resetConsoleSessionForTests());

describe("console session (#2706)", () => {
  it("is off when the gateway has no login routes", async () => {
    assert.equal(await fetchLoginConfig(() => json(404, {})), null);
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
});
