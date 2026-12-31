# Refreshing the vendored `@nanobpm/urban` types

`server/crates/nano-server-console/src/urban_types.d.ts` is a single,
self-contained rollup of `@nanobpm/urban`'s public runtime type surface. The
gateway serves it at `GET /console/api/urban-types`, and the Studio editor
registers it as a Monaco extra-lib so an Urban app's own APIs (`AppJobHandler`,
`OperationHandler`, `runFromEnv`, `selectHost`, `createNanoSdkEngineClient`,
`UrbanApp`, `AppApi`, …) light up with full IntelliSense — fully offline, no
`node_modules` read.

Because it's a snapshot, refresh it whenever the `@nanobpm/urban` contract
changes (a bump that adds/renames public types). It does not need to track every
patch — only surface changes developers would author against.

## Refresh command

From a scratch directory outside the checkout, with `VERSION` set to the urban
release to vendor:

```sh
npm init -y >/dev/null
npm i "@nanobpm/urban@$VERSION" rollup rollup-plugin-dts typescript@5

cat > rollup.config.mjs <<'EOF'
import dts from "rollup-plugin-dts";
import ts from "typescript";
export default {
  input: "node_modules/@nanobpm/urban/dist/runtime/index.d.ts",
  output: { file: "urban.runtime.d.ts", format: "es" },
  plugins: [
    dts({
      respectExternal: true,
      // Resolves subpath exports such as `@nanobpm/agentic/transcript`. Without
      // it they stay external imports, which Monaco cannot resolve.
      compilerOptions: {
        module: ts.ModuleKind.ESNext,
        moduleResolution: ts.ModuleResolutionKind.Bundler,
      },
    }),
  ],
};
EOF
./node_modules/.bin/rollup -c rollup.config.mjs
```

Rollup must not print an "Unresolved dependencies" warning.

## Install into the repo

Keep the provenance header (the first comment block) in
`server/crates/nano-server-console/src/urban_types.d.ts`, bump its version line,
then replace everything after the
`// ---------------------------------------------------------------------------`
separator line (the last line of the header comment block) with the freshly
rolled `urban.runtime.d.ts`.

Then check the result from `server/crates/nano-server-console`, as the
`console-ts` CI job does (needs `npm ci` in `console/`).
`src/urban_types_test.ts` checks that the file has no external imports and that
the manifest types accept `api: { enabled: true }`:

```sh
../../../console/node_modules/.bin/tsc -p tsconfig.json
node --experimental-strip-types --test src/urban_types_test.ts
```
