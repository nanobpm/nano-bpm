# App UI isolation (separate app origin)

Issue: https://github.com/nanobpm/nano-bpm/issues/2854

The console embeds a running app's own web UI in an iframe, through the
app-view proxy (`/console/app-view/<name>/…`). By default that proxy is served
on the **console origin**. The console session cookie (`__Host-nano_session`,
see [console-login.md](console-login.md)) is then sent with every request the
app's JavaScript makes, so app code can call `/v2` and `/console/api` as the
signed-in user. Stripping cookies at the proxy does not help: the browser
attaches them before the request reaches it.

Installed apps are trusted by default (operators install them). To remove the
trust between the console and app UIs, serve app UIs from a **separate app
origin**.

This setting does **not** isolate apps from each other. All app UIs share the
one app origin, and a cookie's `Path` only limits which request URLs carry it,
not which same-origin page can start those requests. App A's JavaScript can
therefore make requests under app B's path that carry the
`__Host-nano_app` cookie, which also holds app B's credential. Do not rely on `app-origin` to separate mutually untrusted apps.

## How it works

Set `[security.console] app-origin`. The gateway then:

- **Serves the app origin as an app-only host.** Requests whose `Host` is the
  app origin reach only the app-view proxy (`/console/app-view/…`) and the
  handoff (`/console/auth/app-handoff/…`). `/v2`, `/console/api`, the console
  SPA and the login pages return `404` there, and the gateway's own cookies are
  dropped from those requests. The console session cookie is host-only
  (`__Host-`, no `Domain`), so the browser never sends it to the app origin
  anyway, and no session can be created there.
- **Hands the user over with a short-lived, app-scoped credential, bound to
  the browser that asked for it.** The console's iframe starts at
  `GET /console/auth/app-handoff/<name>` on the console origin. In three steps,
  each with a fresh single-use handle and all within 60 seconds:
  1. With a live console session, the gateway records a pending handoff for
     that session and app and redirects the frame to
     `https://<app-origin>/console/auth/app-handoff/<name>/begin`.
  2. `begin` makes sure the browser holds its app-origin browser credential
     (the `__Host-nano_app` cookie, `HttpOnly; Secure; SameSite=Lax; Path=/`,
     host-only; set here only when the browser has none, and never rewritten
     afterwards), binds the credential to the handoff and redirects back to
     the console handoff URL.
  3. The console mints the redemption token only for the console session that
     started the handoff, and answers with a page that `POST`s it to
     `https://<app-origin>/console/auth/app-handoff/<name>/redeem`. The token
     is only ever in that request body, never in a URL (a `GET` redemption is
     `405`).

  Redemption succeeds only when the browser presents the credential the token
  was bound to (or, for overlapping first-time handoffs, another credential a
  `begin` minted for the same console session within the handoff TTL: two
  `begin`s with no cookie each mint one and the browser keeps the last, so
  both handoffs still redeem), so a token minted for one user cannot sign another browser
  in. It records the grant (credential, app) on the gateway, writes no cookie
  (so overlapping handoffs and redemptions for different apps cannot
  overwrite each other), and returns a small page that navigates to the app. That navigation starts on the app origin, so the app
  request is same-origin (a plain redirect would still count as same-site,
  coming from the console). A sibling host cannot plant a `__Host-` cookie,
  and a plain `nano_app` cookie is never read. An app-view request whose
  console session the gateway cannot capture up front has its app cookie
  dropped before authentication, so every admitted connection carries the
  revocation handle that ends it at console logout. Each console session keeps at most 8 live
  credentials per app; a refresh beyond that drops the oldest.
- **Mints a handoff only for console-origin navigations.** The handoff start
  starts a handoff only when `Sec-Fetch-Site` is `same-origin` or `none`, or the
  header is absent. For `same-site`, `cross-site` or any unknown value it mints
  nothing and returns a non-frameable confirmation page with a link the user
  must follow. Accepted gap: a request with no `Sec-Fetch-Site` header (a
  non-browser client or an old browser) is still allowed, since such a client
  can only mint with a console session it already holds.
- **Accepts each credential only for its app.** The `app-session` provider
  admits a credential in the `__Host-nano_app` cookie only on the app origin
  and only under `/console/app-view/<name>/` for the app it was minted for (the
  cookie holds one credential per app the browser has opened). Everywhere else,
  including `/v2` on either origin and other apps' paths, it is not a
  credential (`401`). It is valid only while the console session it came from
  is live: signing out of the console revokes it, and a proxied app WebSocket
  ends with the session. The proxy never forwards `__Host-nano_app` or
  `nano_app` to the app.
- **Moves browsers off the console origin.** A browser request (one with a
  `Sec-Fetch-*` header or the console session cookie) to
  `/console/app-view/…` on the console origin is redirected (`GET`, `303`) into
  the handoff, or refused (`421`, other methods). Existing links and bookmarks
  keep working. Non-browser API clients of an app (no `Sec-Fetch-*` header, no
  session cookie, authenticated with a bearer token or Basic) keep using the
  console origin unchanged.

The console reads the app origin from `GET /console/auth/config` (`appOrigin`)
and uses it as the origin it expects messages from the iframe to come from
(theme and navigation bridge). In the other direction, an app's runtime must
post to its parent with the **console origin** (or `"*"`), not with
`appOrigin` and not with its own `location.origin`: the parent page lives on
the console origin, so a message targeted at any other origin is silently
dropped.

When `app-origin` is not set, nothing changes: app UIs stay on the console
origin with `allow-same-origin`, and the gateway logs a startup warning that app
UI isolation is off. Isolation needs a console login (`basic`, or an `oidc`
issuer with `console-login`); without one there is no console session to
isolate, the setting is ignored and the gateway logs a warning.

## Why a same-site app origin cannot use the console session

The app origin is same-site with the console (see setup step 1), and the
console session cookie is `SameSite=Lax`, so a browser **does** attach it when
app JavaScript calls the console origin (`fetch(..., {credentials: "include"})`,
a form POST, a WebSocket). Cookie scoping alone does not stop that; the
gateway does:

- **The console session refuses any request that is not same-origin.** A
  request carrying the session cookie with `Sec-Fetch-Site` other than
  `same-origin`/`none`, or with an `Origin` that is not the console's own, is
  rejected (`401`) before it reaches `/v2` or `/console/api`, whatever its
  method. This is the same browser-provenance rule as Basic auth. It is why the
  app origin must not be in the CORS allow-list: an allow-listed `Origin` is
  exempt from that rule.
- **App responses cannot touch the gateway's cookies.** The app-view proxy
  drops any `Set-Cookie` from an app that names `__Host-nano_session`,
  `__Host-nano_login`, `__Host-nano_app` or `nano_app`
  (in any letter case), on either origin, so
  an app cannot log the user out or plant a session. Only the gateway's own
  `__Host-` cookies are guaranteed host-only: the `__Host-` prefix forbids a
  `Domain` attribute, so nothing on the app origin can shadow the console
  session. Every other `Set-Cookie` an app sends is forwarded unchanged,
  including its `Domain` attribute, so an app can set an ordinary cookie for a
  parent domain that also covers the console host. The separate origin does
  not protect such cookies: keep any other cookie that must stay away from
  apps (for example a reverse proxy's session cookie) host-only or
  `__Host-`-prefixed.

## Operator setup

1. **DNS.** Point a second name at the gateway, for example
   `apps.nano.example.com` next to `nano.example.com`. Use a subdomain of the
   console's site: the app cookie is `SameSite=Lax`, so the app origin must be
   same-site with the console for the framed requests to carry it.
2. **TLS.** Serve the app name over HTTPS with a certificate that covers it (a
   SAN or wildcard certificate, or a second certificate on your reverse proxy).
   For local testing, use two distinct names under one test domain over
   HTTPS (for example `nano.test.example` and `apps.nano.test.example` in
   `/etc/hosts`, with a locally trusted certificate covering both). Plain
   `http` is accepted only for loopback, but it cannot complete the iframe
   handoff: distinct loopback hosts are separate browser sites (the
   `SameSite=Lax` cookies are withheld), and the same host on another port is
   refused (see below).
3. **Reverse proxy.** Route the app name to the same gateway and **preserve the
   `Host` header**: the gateway tells the two origins apart by `Host`. "The
   same gateway" means the same gateway **process**, not just the same backend
   pool: console sessions, pending handoffs and app grants are held in that
   process's memory, so behind a load balancer the session affinity must span
   **both** hostnames (a browser's console-host and app-host requests must
   reach the same replica), or the handoff fails with `401`.
   A non-loopback `Host` trips the default local-operator console policy, so
   the app-view proxy answers `403` even with the proxy on the same machine:
   set `NANOBPM_CONSOLE_REMOTE=on` for this setup. Note that this also opens
   the console API (`/console/api/**`) to remote peers, so keep the gateway's
   authentication on and expose it only through the reverse proxy.
4. **Config.**

   ```toml
   [security.console]
   app-origin = "https://apps.nano.example.com"
   ```

   The value must be an origin only: scheme, host and optional port; no path,
   query, fragment or credentials. The gateway refuses to start otherwise.
   It must be a **different host** from the console, not only a different
   port: browsers share cookies across ports, so the handoff refuses (`421`)
   when the console is on the app origin's host.
   It must also not be listed in the CORS allowed origins
   (`NANOBPM_CORS_ORIGINS`): the console session trusts cross-origin requests
   from allow-listed origins, so listing the app origin would let app
   JavaScript call `/v2` as the signed-in user. The gateway refuses to start if
   it is.
5. Restart the gateway, then open an app in the console. The frame's URL is on
   the app origin, and `GET https://apps.nano.example.com/v2/topology` returns
   `404`.

   Restarting does not unload app frames already open in browsers, nor
   unregister service workers an app registered while it was served from the
   console origin: those can keep running app code on the console origin.
   After enabling isolation, have users close old console tabs and clear the
   console origin's site data (cookies and storage, including service workers)
   before signing back in.

## Request logging

With `DEBUG_REST` enabled the gateway logs every request. For the auth routes
(`/console/auth/…`, which includes the handoff) it logs the path only, never
the query string or the request and response bodies, since those carry
handoff handles and tokens, OIDC codes and passwords.
