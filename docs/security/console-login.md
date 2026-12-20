# Console login

This page covers signing in to the web console (https://github.com/nanobpm/nano-bpm/issues/2706). It is part of the pluggable security provider epic (https://github.com/nanobpm/nano-bpm/issues/2533); see [README.md](README.md) for the gate and its providers.

## When it is on

Console login is on when the provider chain can sign in a person:

- `basic` is in `providers`: the console shows a username/password form (never the browser's Basic prompt).
- An `oidc` issuer has a `[security.oidc.console-login]` table: the console offers "Sign in with <issuer>", an OpenID Connect authorization-code flow with PKCE (S256), `state` and `nonce`.

At most one issuer can be the console login provider. Without either, nothing changes: no `/console/auth/*` routes exist, and loopback works as before.

```toml
[security]
providers = ["loopback", "oidc", "basic"]

[security.console]
session-ttl-secs = 28800        # upper bound on a session; default 8 h
# app-origin = "https://apps.nano.example.com"  # serve app UIs from a separate origin
# console-origin = "https://nano.example.com"   # the one console hostname allowed to open apps there

[[security.oidc]]
name = "corp"
issuer = "https://login.example.com/realms/corp"
audiences = ["nano-api"]

[security.oidc.console-login]
client-id = "nano-console"
# client-secret = "..."         # only for a confidential client
# redirect-uri = "https://nano.example.com/console/auth/oidc/callback"
# scopes = ["openid", "profile", "email"]
```

`redirect-uri` defaults to `<scheme>://<Host>/console/auth/oidc/callback`, with `http` only for a loopback host. Behind a TLS-terminating reverse proxy whose address is listed in `NANOBPM_TRUSTED_PROXIES`, the scheme is taken from its `X-Forwarded-Proto` header instead (so `https://localhost:<port>` gets an `https` callback); the header is ignored from any other peer. Set `redirect-uri` explicitly when the proxy is not trusted. Register that URI with the IdP. The authorization and token endpoints come from the issuer's discovery document unless `authorization-endpoint` / `token-endpoint` are set.

## Sessions

A successful login creates a server-side session. The browser holds only its random id, in the cookie `__Host-nano_session` (`HttpOnly; Secure; SameSite=Lax; Path=/`). The gateway stores a SHA-256 hash of the id, never the id itself.

- The session carries the signed-in user's principal: `basic` users as their username, OIDC users as `oidc:<issuer>:<sub>`. Every console and `/v2` request from the browser runs as that principal, so authorization and the audit record see the user, not the console.
- An OIDC session ends when its ID token expires; a Basic session after `session-ttl-secs`. Both are capped by `session-ttl-secs`.
- The cookie is refused on a cross-site request (`Sec-Fetch-Site: cross-site`), and login and logout require a same-origin `POST`.
- `POST /console/auth/logout` deletes the session on the server and clears the cookie.
- Sessions live in memory: a gateway restart signs everyone out.
- A Falcon WebSocket opened with the session cookie ends when the session is logged out or expires (re-checked on every frame and every 5 s).
- The app-view proxy never forwards the gateway's own cookies (`__Host-nano_session`, `__Host-nano_login`, `__Host-nano_app`, and the legacy `nano_app`) to an app; the app's own cookies pass through.
- By default embedded app UIs run on the console origin, where their JavaScript can use this session. Set `app-origin` to serve them from a separate origin instead: see [app-ui-isolation.md](app-ui-isolation.md).

The console reads the user from `GET /v2/authentication/me` (the standalone console, which has no `/v2`, from `GET /console/auth/session`) and shows a "Sign out" button when `canLogout` is true. When a request comes back `401` (the session ended), it returns to the login page and then to where the user was.

## Routes

| route | what it does |
|---|---|
| `GET /console/auth/login` | Login page (form and/or "Sign in with ..."). |
| `POST /console/auth/login` | Basic form login (`username`, `password`, `return`). |
| `GET /console/auth/oidc/start` | Starts the OIDC flow; binds `state` to the browser with a short-lived cookie. |
| `GET /console/auth/oidc/callback` | Exchanges the code (with the PKCE verifier) and verifies the ID token (signature, `iss`, `aud` = client id, `exp`, `nonce`). |
| `POST /console/auth/logout` | Ends the session. |
| `GET /console/auth/session` | The session's user (`username`, `canLogout`); `401` without a live session. |
| `GET /console/auth/config` | What the console needs to know (which login methods exist, and the `appOrigin`). |
| `GET /console/auth/app-handoff/<name>` | Console origin, with `app-origin` set: records a pending handoff and sends the browser to the app origin's `/begin`; called again with the one-time handle `/begin` returns, mints the single-use token and returns a page that `POST`s it to `/redeem` ([app-ui-isolation.md](app-ui-isolation.md)). |
| `GET /console/auth/app-handoff/<name>/begin` | App origin: binds the pending handoff to the browser's app credential. A browser that already holds a `__Host-nano_app` the gateway issued to this console session reuses it (no `Set-Cookie`); a first-time browser instead gets only the bootstrap cookie, which grants no access. Returns the browser to the console, which mints the token and auto-`POST`s it to `/redeem`. |
| `POST /console/auth/app-handoff/<name>/redeem` | App origin: redeems the token and records the server-side grant for the app. For a handoff bound to the bootstrap cookie it is the response that sets `__Host-nano_app` (every redemption bound to the same bootstrap gets the same credential); otherwise it sets no cookie. Returns a page that navigates to the app. `GET` answers `405`. When a first-time handoff fails, check this response for the app cookie. |

These routes are exempt from authentication. A browser navigation to a console page without a session is redirected (`303`) to the login page.

## Tests

`server/tests/security_console_login.rs` covers the flows against the gateway with hand-made requests. `console/e2e-tls/` runs them in real Chromium, over TLS behind Caddy, with the IdP on another site (https://github.com/nanobpm/nano-bpm/issues/2855); see its README.

## Standalone console

The standalone console (`--console-standalone`) uses the same security gate and console login as the gateway, built from the same config file. It no longer has its own token check.
