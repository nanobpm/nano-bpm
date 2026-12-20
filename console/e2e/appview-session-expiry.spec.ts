// Expired-session app handoff guard (issue #3482).
//
// With console login on, an expired session makes the gateway answer the app
// iframe with its login page, which refuses framing (`frame-ancestors 'none'`):
// the pane goes blank and nothing inside the frame can tell the shell. On every
// iframe load the shell re-checks `/console/auth/session`; a 401 must send the
// TOP window to sign-in, returning to the app route. Only a real browser proves
// this: the blocked frame's load event and the CSP enforcement are both browser
// behaviour a unit test cannot exercise.
//
// Studio profile — the `/apps/:name` route is Studio-only.

import { expect, test } from "@playwright/test";
import {
  resetTourState,
  stubApp,
  stubConsoleApi,
  suppressStartupPanel,
} from "./fixtures.ts";

test("a blocked login frame sends the shell to sign-in with the app return URL", async ({
  page,
}) => {
  await stubConsoleApi(page, {
    projects: [{ name: "urban", running: true }],
  });
  await stubApp(page, { name: "urban", label: "Urban" });
  await resetTourState(page);
  await suppressStartupPanel(page);

  // Registered after stubApp, so these take precedence over its handlers.
  await page.route("**/console/auth/config", (route) =>
    route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        loginEnabled: true,
        basic: true,
        oidc: null,
        loginPath: "/console/auth/login",
        logoutPath: "/console/auth/logout",
        appOrigin: null,
      }),
    }),
  );
  // The expired session: the frame gets the unframeable login document.
  await page.route("**/console/app-view/urban/**", (route) =>
    route.fulfill({
      status: 200,
      contentType: "text/html",
      headers: { "content-security-policy": "frame-ancestors 'none'" },
      body: "<!doctype html><title>Sign in</title><main id=login>Sign in</main>",
    }),
  );
  let sessionChecks = 0;
  await page.route("**/console/auth/session", (route) => {
    sessionChecks++;
    return route.fulfill({
      status: 401,
      contentType: "application/json",
      body: JSON.stringify({ error: "unauthorized" }),
    });
  });
  await page.route("**/console/auth/login**", (route) =>
    route.fulfill({
      status: 200,
      contentType: "text/html",
      body: "<!doctype html><title>Console sign in</title><h1>Sign in</h1>",
    }),
  );

  await page.goto("apps/urban");

  await page.waitForURL(/\/console\/auth\/login\?/);
  const url = new URL(page.url());
  expect(url.pathname).toBe("/console/auth/login");
  expect(url.searchParams.get("return")).toBe("/console/apps/urban");
  expect(sessionChecks).toBeGreaterThan(0);
});
