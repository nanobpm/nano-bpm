# oidc

JWT bearer tokens from one or more OpenID Connect issuers. Part of
https://github.com/nanobpm/nano-bpm/issues/2533. For the config file location
and the provider chain, see [README.md](README.md).

```toml
[security]
providers = ["loopback", "oidc"]

[[security.oidc]]
name = "keycloak"
issuer = "https://idp.example.com/realms/camunda"
audiences = ["nano-api"]               # empty = audience not checked
client-id-claim = "azp"                # default "azp"
username-claim = "preferred_username"  # default "sub"
prefer-username-claim = false          # default false
groups-claim = "groups"                # optional; string or array claim
# jwks-uri = "https://..."             # skip discovery
# additional-jwks-uris = ["https://..."]

[[security.oidc]]
name = "entra"
issuer = "https://login.microsoftonline.com/<tenant>/v2.0"
audiences = ["api://nano"]
```

## Behaviour

- The token's `iss` selects the issuer. A bearer that is not a JWT, or a JWT
  from an issuer that is not configured, is not an OIDC credential: the next
  provider in the chain is asked (with none left, the request gets `401`).
- A JWT from a configured issuer that fails validation is rejected with `401`;
  no later provider is asked.
- Validation: signature, `exp` / `nbf` with 30 s leeway, `iss`, and `aud`
  against `audiences` (any match; with `audiences` set, a token without `aud`
  is rejected). Only RS256/384/512, PS256/384/512, ES256/384
  and EdDSA are accepted; `none` and HS* are always rejected.
- Keys: the JWKS from `<issuer>/.well-known/openid-configuration` (or
  `jwks-uri`), plus `additional-jwks-uris`, fetched on first use and cached for
  an hour. A token with an unknown `kid` causes exactly one refetch, at most once
  every 10 s per issuer, so key rotation at the IdP is picked up without a
  restart and random `kid`s cannot hammer the IdP. Each fetch request times out
  after 5 s. An IdP that is down at startup does not stop the gateway; its
  tokens are rejected (`unavailable`) until it answers.
- Transport: `issuer`, `jwks-uri`, `additional-jwks-uris`, the discovered
  `jwks_uri` and every redirect must be `https` (plain `http` only on a loopback
  host, for local test IdPs); otherwise config load or the fetch fails.

## Principal mapping

| Token | Principal |
| --- | --- |
| `prefer-username-claim = true` and `username-claim` present | `User`, id = that claim |
| `client-id-claim` present (client-credentials tokens) | `Client`, id = that claim |
| only `username-claim` present | `User`, id = that claim |
| neither | rejected |

`groups-claim` fills the principal's groups; all claims are kept for the
authorizer.

## Camunda SDKs

A Camunda 8 SDK with `CAMUNDA_AUTH_STRATEGY=OAUTH` fetches a token with the
client-credentials grant from `CAMUNDA_OAUTH_URL` and sends it as
`Authorization: Bearer`. Point `CAMUNDA_OAUTH_URL` at the IdP's token endpoint
and set `CAMUNDA_TOKEN_AUDIENCE` to one of the issuer's `audiences`.

Tokens are never logged; JWKS fetch failures log the issuer name and error only.
