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
