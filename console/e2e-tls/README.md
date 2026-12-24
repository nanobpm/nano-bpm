# Console login e2e over TLS, behind a proxy

Real-browser tests for console login (https://github.com/nanobpm/nano-bpm/issues/2855). Unlike the journey suite in `../e2e/`, nothing is stubbed: each stack boots

- a mock OpenID Connect provider (`harness.ts`, `node:http`) at `http://127.0.0.1:<port>`: a different site from the console, so the return to the callback is a real cross-site navigation;
- the gateway binary, with `[security] providers` and `[security.oidc.console-login]` in `NANOBPM_CONFIG`;
- Caddy at `https://localhost:<port>`, terminating TLS with its internal CA and adding `X-Forwarded-For/-Proto/-Host` in front of the gateway.

Chromium then applies the `__Host-`/`Secure`/`HttpOnly`/`SameSite` rules and stamps `Sec-Fetch-*` and `Origin` itself.

What `console-login.spec.ts` checks:

- the session and state-binding cookies are stored with `Secure; HttpOnly; SameSite=Lax; Path=/` and no `Domain`, the browser sends them back, and script never sees them;
- the cross-site return from the IdP still carries the Lax binding cookie, and a cross-site `POST` to logout does not end the session;
- the callback refuses a forged `state`, a callback replayed in another browser (no binding cookie), and a `state` used twice;
- an expired session (ID token lifetime) sends a navigation back to the login page with its return path;
- `X-Forwarded-*` headers count only from a peer in `NANOBPM_TRUSTED_PROXIES`, and even then never as a credential-free loopback request.

What `app-handoff.spec.ts` checks (https://github.com/nanobpm/nano-bpm/issues/3536): with `[security.console] app-origin` set, the console at `https://console.example.com:<port>` and the app origin at `https://apps.example.com:<port>` are two same-site hosts behind one Caddy (Chromium maps both to 127.0.0.1 with `--host-resolver-rules`; `*.localhost` would not do, since each `*.localhost` host is its own site). The handoff runs inside an iframe of a console page:

- the `__Host-nano_app` cookie set inside the frame is stored host-only on the app host (`Secure; HttpOnly; SameSite=Lax`), never on the console host, and the frame is authenticated to the app;
- the cookie survives: a second handoff in a new iframe keeps its value and stays authenticated, and the same request without it is refused;
- two first-time handoffs started at once, with no app cookie yet, both land authenticated under one cookie.
- a request the app frame makes to the console host's API carries the console session cookie (same-site, `SameSite=Lax`) and the gateway refuses it (401); the test reads the gateway's response from the network, not a browser CORS error (https://github.com/nanobpm/nano-bpm/issues/3648).
- the app origin serves no API: `/v2` is 404 there, even from the authenticated app frame;
- signing out of the console (`POST /console/auth/logout`) revokes the frame's app session: the cookie the browser still holds is refused (401);
- a bookmarked hash-routed deep link (`/console/app-view/<app>/#/route` on the console host) lands on the app host with its fragment intact (https://github.com/nanobpm/nano-bpm/issues/3746).

## Running it

```bash
make generate
mkdir -p console/dist && echo stub > console/dist/index.html   # or a real console build
(cd server && cargo build --features console)
# Caddy 2.x: a package, or the release tarball from https://github.com/caddyserver/caddy/releases
cd console && npm ci && npx playwright install chromium
NANO_GATEWAY_BIN=<cargo target dir>/debug/nanobpm-gateway-rest-server \
CADDY_BIN=$(command -v caddy) npm run test:e2e:tls
```

Both binaries are required: the suite fails, never skips, without them. CI runs it as `server (console login TLS e2e)`, part of `server (clippy + test)`, with the gateway from the `server-build` archive and a pinned, checksummed Caddy.

## Readiness probes

A probe must be as strong as the protocol the test speaks (#3763). The proxy is
ready only once a TLS handshake for `localhost` completes and the leaf verifies
against Caddy's own root (`<storage>/pki/authorities/local/root.crt`;
`waitForTls` in `readiness.ts`). Certificate checks are never disabled. Caddy opens its socket before its internal CA and leaf cert
exist, so a TCP connect alone races the first browser request. The gateway is
plain HTTP behind the proxy, so a TCP probe is sufficient there; the mock IdP
is in-process and listening before `MockIdp.start` returns.
`readiness.spec.ts` pins this.
