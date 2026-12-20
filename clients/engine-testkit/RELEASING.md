# Releasing `@nanobpm/engine-testkit`

The engine-facing `assertThat*` DSL (Tier A of issue #894), co-located with
`engine-wasm` so it asserts over the same read-model build. Pure TypeScript,
**zero runtime dependencies**, no wasm — so releasing is just build + test +
publish (no engine build / wasm sync, unlike `../nano-bernd`).

## One-time setup

Publishing uses **npm OIDC trusted publishing** — there is no `NPM_TOKEN`
secret. Instead the package is bound to this repository + release workflow on
npmjs.com, and the CI job mints a short-lived publish token via GitHub OIDC.

### 1. Publish the initial version once, locally

A Trusted Publisher can only be configured on a package that already exists, so
the first publish is done by hand by a maintainer with `@nanobpm` publish
rights:

```bash
cd clients/engine-testkit
npm ci
npm run build
npm test
npm login                 # if not already authenticated
npm publish --access public
```

### 2. Configure the Trusted Publisher on npmjs.com

On <https://www.npmjs.com/package/@nanobpm/engine-testkit> → **Settings** →
**Trusted Publisher** → **GitHub Actions**, set:

| Field                | Value                             |
|----------------------|-----------------------------------|
| Organization / user  | `nanobpm`                         |
| Repository           | `nano-bpm`                        |
| Workflow filename    | `release-engine-testkit-npm.yml`  |
| Environment          | *(leave blank)*                   |

After this, every engine `v*` release tag publishes it automatically with no
secret. Provenance stays disabled (it requires a public source repository).

## Cutting a release

There is no separate release. Since #3833, `@nanobpm/engine-testkit` ships
with the engine, at the engine's version: `server vX.Y.Z` <=>
`@nanobpm/engine-testkit X.Y.Z`, published from the same `v*` tag as the
gateway and `@nanobpm/engine-wasm` (see [`RELEASE.md`](../../RELEASE.md)).

- `package.json` carries only the placeholder version `0.0.0-engine`
  (`ENGINE_TESTKIT_PLACEHOLDER_VERSION` in `scripts/release-tags.mjs`; a test
  fails on anything else). Never bump it by hand.
- On the `v*` tag, the `release-engine-testkit-npm` workflow checks the tag
  against `server/Cargo.toml`, stamps that version into `package.json`, then
  builds, tests and publishes (`--tag latest`).
- Verify on <https://www.npmjs.com/package/@nanobpm/engine-testkit>.

Versions up to 0.2.0 were released on their own `engine-testkit-npm-v*` train,
which is retired.
