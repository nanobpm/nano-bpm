// Live-browser + TLS-proxy validation of the `basic` security provider (#2572).
// Unlike the console journey suite, this one runs a REAL gateway (binary from
// NANOBPM_GATEWAY_BIN) behind a TLS-terminating proxy; see harness.ts.

import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
  testDir: ".",
  testMatch: /.*\.spec\.ts$/,
  // One stack per file, serial: the tests share a gateway and its users file.
  workers: 1,
  fullyParallel: false,
  // No retries, anywhere (AGENTS.md): a check that only passes on a second
  // attempt is reporting a real defect.
  retries: 0,
  forbidOnly: !!process.env.CI,
  reporter: process.env.CI ? [["list"], ["junit", { outputFile: "junit-results/security-basic.xml" }]] : "line",
  use: {
    ...devices["Desktop Chrome"],
    // The proxy's certificate is self-signed per run.
    ignoreHTTPSErrors: true,
    trace: "retain-on-failure",
  },
});
