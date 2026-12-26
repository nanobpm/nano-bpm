# static-tokens

Part of https://github.com/nanobpm/nano-bpm/issues/2533. The `static-tokens`
provider authenticates `Authorization: Bearer <token>` requests against a set
of **named** tokens. The server stores only hashes and compares them in
constant time. For the general schema and the provider chain, see
[README.md](README.md).

## Sources

- **Tokens file** (recommended): `[security.static-tokens] file = "<path>"` in
  the security config file (`--config <path>.toml` or `NANOBPM_CONFIG`).
- **`NANOBPM_API_TOKEN`** (shorthand, at least 32 characters): one token named
  `default`, used only when no tokens file is configured. When both are set,
  the file wins and startup warns that the variable is ignored. The warning
  names the variable, never its value.

## Tokens file format

```toml
[[token]]
name = "ci-pipeline"            # becomes the Principal id
hash = "sha256:3f1c…"           # from `nanobpm security hash --kind token`
groups = ["deployers"]          # optional
tenants = ["tenant-a"]          # optional

[[token]]
name = "worker-fleet"
hash = "$argon2id$v=19$m=19456,t=2,p=1$…"   # argon2 PHC strings also work
```

- `name` must be non-empty and unique. `hash` is `sha256:<64 hex>` or an
  argon2 PHC string. Unknown keys are rejected.
- Any number of tokens are valid at the same time. An authenticated request
  becomes a `Client` principal whose id is the token name, with that entry's
  groups and tenants.
- Plain tokens never go in the file. Neither tokens nor hashes are logged; a
  rejected file is reported by its path only.

## Hashing a token

```sh
(umask 077; openssl rand -hex 32 > new-token)   # owner-only (0600), >= 32 chars
nanobpm security hash --kind token < new-token
# sha256:…
```

A token must be sendable as `Authorization: Bearer <token>`. Two rules apply:

- **New tokens** (the hash command): only the RFC 6750 token68 characters
  `A-Z a-z 0-9 - . _ ~ + /`, optionally followed by trailing `=`. Anything
  else is refused.
- **`NANOBPM_API_TOKEN`** (legacy env token): for compatibility it accepts any
  visible ASCII (`0x21`-`0x7E`, e.g. `!` and `:` too), but no whitespace,
  control or non-ASCII characters.

`new-token` holds the plain token, so it is created owner-only (`umask 077`)
and other local users cannot read it. Hand it to the client through your secret
store, then delete it (`shred -u new-token` or `rm new-token`). Never commit it
or leave it next to the tokens file.

The command reads the token from stdin, so it does not land in shell history.
It refuses tokens shorter than 32 characters and prints the `sha256:` hash.
SHA-256 is enough because tokens are long random values. Argon2 hashes are
accepted too, but they cost more CPU on every request, so they are capped: at
most 4 argon2 entries per file, with `m` <= 65536 KiB, `t` <= 4 and `p` <= 4,
and at most 2 argon2 verifications run at once (a saturated verifier answers
`503`, retryable). A file over these limits is rejected like a malformed one.
There is no limit on the number of `sha256:` entries.

## Hot reload

The server polls the file every 2 seconds (the `WatchedFileFactory` period), so
changes apply within that period, without a restart:

- Adding or removing an entry takes effect on the next poll.
- A malformed or unreadable file is **ignored**: the last good token set stays
  in force, and an error naming only the path is logged. Fix the file and the
  next poll picks it up.
- At startup, a missing or malformed file stops the server from starting.
- **Write the file atomically**: write a temporary file in the same directory,
  then `mv` it over the tokens file. An in-place edit can be polled half
  written; if the partial file still parses, the tokens cut off from it are
  rejected until the next poll.

## Rotation runbook

1. **Add** the new token: generate it, hash it, and add a new `[[token]]`
   entry with a new name (e.g. `ci-pipeline-2026-12`) next to the old one.
   Both are valid within 2 seconds.
2. **Move clients** to the new token. Watch the per-principal metrics or the
   audit log (principal = token name) until the old name gets no traffic.
3. **Remove the old entry** from the file. Requests that use it get `401`
   within one poll period. The other tokens are unaffected.
4. **Revoke** a leaked token by deleting its entry. No restart or cache
   flush is needed for REST: `static-tokens` creates no sessions, every REST
   request and every new Falcon WebSocket upgrade is checked against the
   current file, so they are rejected after the next poll. **An already open
   Falcon WebSocket session keeps the principal it was upgraded with** and is
   not re-checked on later frames. To cut off a leaked token completely,
   also close its open Falcon sessions (restart the affected gateways). Pinned by
   `revoked_token_is_refused_on_new_upgrades_but_open_session_keeps_its_principal`
   in `server/tests/security_falcon_session.rs`.
   Check the audit log for requests made under that principal name.

To move off `NANOBPM_API_TOKEN`, create a file with an entry named `default`
that holds the hash of the current env token, configure the file and restart
once. Then rotate as above. If the env token is not token68 (it contains, say,
`!` or `:`), the hash command refuses it: compute the hash directly instead,
or rotate straight to a new token68 token. This prints exactly the value the
server parses (`shasum` works on macOS and Linux; `sha256sum` appends `  -`,
which the server rejects):

```sh
printf 'sha256:%s\n' "$(printf %s "$NANOBPM_API_TOKEN" | shasum -a 256 | cut -d' ' -f1)"
```

The server trims surrounding whitespace from the env token before hashing, so
the value you hash must already be trimmed.
