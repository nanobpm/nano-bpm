// Node `--import` hook: resolve the bare `typescript` specifier to the
// `@typescript/typescript6` compatibility package (issue #2458).
//
// TypeScript 7 is the native (Go) compiler. Its `typescript` npm package ships
// the `tsc` binary but no JavaScript compiler API, so build tools that
// `import ts from "typescript"` (e.g. `@hey-api/openapi-ts`, which builds its
// output with `ts.factory`) crash with `Cannot read properties of undefined`.
// The TypeScript team publishes the 6.x API as `@typescript/typescript6` for
// exactly these tools. The packages here depend on `typescript@7` for `tsc`
// (type-checking) and on `@typescript/typescript6` for the API; this hook makes
// one tool process see the API under its usual name, without touching how the
// package's own `tsc` resolves.
//
// Usage (from a package that installs `@typescript/typescript6`):
//   node --import <repo>/scripts/ts6-api-hook.mjs node_modules/@hey-api/openapi-ts/dist/run.mjs
// Use dist/run.mjs, not bin/run.js: bin/run.js re-launches dist/run.mjs in a
// child process (spawnSync), which does not inherit this `--import` hook, so
// the child would load TypeScript 7's `typescript` and crash.
// (see the `gen` script of engine-wasm/readmodel-types and `gen:api` of console).
//
// Resolution stays relative to the importing module, so the importing package's
// own `node_modules/@typescript/typescript6` is used; a missing install fails
// loudly with ERR_MODULE_NOT_FOUND instead of falling back to TypeScript 7.

import { registerHooks } from "node:module";

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "typescript") {
      return nextResolve("@typescript/typescript6", context);
    }
    return nextResolve(specifier, context);
  },
});
