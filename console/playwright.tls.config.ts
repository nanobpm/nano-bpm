// Playwright config for the console-login TLS/proxy e2e (#2855).
//
// Unlike the journey suite (playwright.config.ts), nothing here is stubbed: the
// specs boot the real gateway (NANO_GATEWAY_BIN), a mock OIDC provider and a
// TLS-terminating Caddy (CADDY_BIN) per stack, and drive real Chromium, so the
// browser itself applies the __Host-/Secure/SameSite cookie rules and stamps
// Sec-Fetch-*/Origin. See e2e-tls/README.md.

import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
  testDir: "./e2e-tls",
  use: {
    ...devices["Desktop Chrome"],
    // Caddy serves `https://localhost` from its internal CA, which is never
    // installed into a trust store.
    ignoreHTTPSErrors: true,
    trace: "retain-on-failure",
  },
  // No retries, anywhere (AGENTS.md). One worker: each describe owns its
  // processes and the specs share no state across workers.
  workers: 1,
  retries: 0,
  forbidOnly: !!process.env.CI,
  timeout: 60_000,
  outputDir: "test-results-tls",
  reporter: process.env.CI ? [["list"], ["junit", { outputFile: "junit-results/console-login-tls.xml" }]] : "line",
});
