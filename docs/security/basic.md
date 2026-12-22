# basic

Part of https://github.com/nanobpm/nano-bpm/issues/2533. The `basic` provider
authenticates human users with `Authorization: Basic <base64(username:password)>`.
For the overall chain, config file location and the `from_config` seam, see
[README.md](README.md).

## Enabling it

Point `[security.basic] file` at a users file and list `basic` in the chain:

```toml
[security]
providers = ["loopback", "basic"]

[security.basic]
file = "/etc/nano/users.toml"
```

## The users file

A TOML list of `[[user]]` tables. `hash` is an **argon2id** PHC string; plaintext
passwords, other algorithms and incomplete hashes (missing salt or output, a
version other than `v=19`, invalid parameters) are rejected. `groups` and `tenants` are optional
and become the principal's groups and tenants (used by authorizations).

```users-toml
[[user]]
username = "alice"
hash = "$argon2id$v=19$m=19456,t=2,p=1$OadYT2lkdoIRGAbZmgbEhg$WQmbRE8liSsQaAh0VSqFKhAEVMrdYf6XB55VoKQ4mYA"
groups = ["ops"]
tenants = ["tenant-a"]

[[user]]
username = "bob"
hash = "$argon2id$v=19$m=19456,t=2,p=1$OadYT2lkdoIRGAbZmgbEhg$WQmbRE8liSsQaAh0VSqFKhAEVMrdYf6XB55VoKQ4mYA"
```

Rules: usernames are unique, non-empty and contain no `:`; unknown keys are an
error. An unreadable or malformed file refuses startup.

## Hashing a password

```sh
IFS= read -rs PW && printf '%s' "$PW" | nanobpm-gateway-rest-server security hash --kind password; unset PW
```

`IFS= read -rs` prompts without echoing (and `IFS=` keeps leading and trailing spaces in the password), and the password is passed on stdin, so it
never appears on the command line or in shell history (`printf` is a shell
builtin, so it is not visible in the process list either). The
output is an argon2id hash with the default parameters (19 MiB, 2 passes, 1 lane)
and a random salt; paste it into `hash`. Hash every user with this command: an
unknown username is checked against a dummy hash with the same parameters, so a
user hashed with different parameters would make "wrong password" and "unknown
user" take measurably different times.

## Changing users without a restart

The file is watched (default poll period 2 s). Adding a user, changing a
password (replacing its `hash`) or removing a user takes effect within one poll
period. If an edit leaves the file malformed, the last good user list stays in
force and an error naming the path (never its contents) is logged; fix the file
and the next poll picks it up.

## Decisions

| Request | Result |
| --- | --- |
| No `Authorization` header, or another scheme (`Bearer`, …) | abstains; the next provider decides |
| `Basic` with bad base64, no `:`, or an empty username | 401 (`malformed`) |
| Unknown user, or wrong password | 401 (`invalid_credential`), same timing |
| Valid | principal kind `user`, id = username, with the file's groups and tenants |

A `Basic` credential that `basic` rejects is final: no later provider is tried.
Passwords, hashes and the header are never logged; failures are counted by
provider and reason only. REST and the Falcon WebSocket upgrade get the same
decision.

With `basic` enabled, a `401` carries `WWW-Authenticate: Basic realm="nano",
charset="UTF-8"` (before `Bearer`), so browsers prompt for credentials. Password
verification runs on a bounded blocking pool, never on the async request
workers, so a flood of Basic requests cannot stall unrelated traffic.

## Browser checks

`e2e/security-basic` runs these rules in a real browser behind a
TLS-terminating proxy: cached Basic credentials work same-origin and are refused
on cross-origin fetches, cross-site form posts and cross-origin WebSocket
upgrades; console sign-in and logout; and live credential changes. See its
README for how to run it.
