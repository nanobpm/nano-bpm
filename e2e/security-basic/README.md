# Live-browser security checks: the `basic` provider

https://github.com/nanobpm/nano-bpm/issues/2572. The gateway tests in
`server/tests/security_basic.rs` prove the `basic` provider's decisions with
synthetic headers over plain TCP. This suite proves the same policy holds for what
a real browser (Chromium, via Playwright) sends through a real TLS hop:

```
browser ──https──▶ TLS-terminating proxy (https://localhost:P) ──http──▶ gateway
browser ──https──▶ attacker site (https://127.0.0.1:Q, a different site)
```

The proxy (`harness.ts`, Node standard library only) acts like Caddy's
`reverse_proxy`: it terminates TLS with a per-run self-signed certificate, keeps
`Host`, and adds `X-Forwarded-For` / `X-Forwarded-Proto`. It records each request
and the gateway's status, so the cross-origin checks can assert the server's
decision even where the browser hides the response from the attacking page.

What `basic.spec.ts` checks:

- the proxy hop makes requests remote (the loopback provider does not admit
  them), so no refusal below passes vacuously;
- a browser is never prompted for Basic (browser 401s carry no Basic challenge);
- a browser holding alice's Basic credentials can use them same-origin
  (navigation, `fetch`, the Falcon WebSocket);
- the same cached credentials are refused when another site makes the browser
  send them: a credentialed cross-origin `fetch`, an auto-submitted cross-site
  form POST, and a cross-origin WebSocket upgrade (each check also asserts the
  credentials really were sent);
- same-origin console sign-in works, another site cannot ride the session,
  and logout ends it;
- changing a password or removing a user in the users file takes effect
  without a restart.

## Running it

It needs a gateway binary built with the `console` feature:

```sh
make generate                                   # once, for server/
mkdir -p console/dist && echo stub > console/dist/index.html   # if not built
(cd server && cargo build --features console --bin nanobpm-gateway-rest-server)
cd e2e/security-basic
npm ci
npx playwright install chromium
NANOBPM_GATEWAY_BIN=<cargo target dir>/debug/nanobpm-gateway-rest-server npm test
```

`openssl` must be on `PATH` (for the certificate). CI runs it as
`server (security e2e)`, a member of the required `server (clippy + test)`
aggregate, with the binary from the server test archive. No retries: a check that
only passes on a second attempt is a defect.
