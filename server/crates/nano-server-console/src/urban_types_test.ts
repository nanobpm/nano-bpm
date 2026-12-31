// Guards the vendored `@nanobpm/urban` type surface (`urban_types.d.ts`), which the
// Studio editor registers as Monaco's only source of those types. The type cases are
// checked by `tsc -p tsconfig.json`; the rest run under `node --test`.
// Refresh the vendored file as described in `scripts/vendor-urban-types.md`.
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { assertEquals } from "./test_support.ts";
import type { AppManifest, readApiBinding } from "./urban_types.d.ts";

type Api = NonNullable<AppManifest["api"]>;

test("the vendored manifest types accept an api binding with or without a spec", () => {
  const bindings: Api[] = [
    { enabled: true },
    { spec: "openapi.json" },
    { enabled: true, spec: "openapi.json" },
    // @ts-expect-error `api` is typed, not `any`: a wrong field type is rejected.
    { enabled: "yes" },
  ];
  assertEquals(bindings.length, 4);
});

test("the vendored resolved binding always has a spec", () => {
  const resolved: NonNullable<ReturnType<typeof readApiBinding>> = { spec: "openapi.yaml" };
  // The defaults are applied, so `spec` is a `string`, never `undefined`.
  const spec: string = resolved.spec;
  assertEquals(spec, "openapi.yaml");
});

test("the vendored types are self-contained", () => {
  // Monaco cannot resolve another package, so an import would silently become `any`.
  const source = readFileSync(new URL("./urban_types.d.ts", import.meta.url), "utf8");
  const imports = source
    .split("\n")
    .filter((line) => /^(import|export)\b.*\bfrom\s*["']/.test(line) || /^import\s*["']/.test(line));
  assertEquals(imports, []);
});
