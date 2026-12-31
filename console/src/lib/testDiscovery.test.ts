import { test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

// `npm test` relies on Node's default `--test` discovery (and an explicit
// `*.test.ts` glob for process-explorer), neither of which runs `.test.tsx`.
// A `.test.tsx` suite therefore needs a sibling `.test.ts` that imports it, or
// it is typechecked but never executed.

const roots = ["../../src", "../../../process-explorer/src"].map((p) =>
  fileURLToPath(new URL(p, import.meta.url)),
);

/// The `.test.tsx` suites under `root` that no sibling `.test.ts` imports.
function undiscovered(root: string): string[] {
  return readdirSync(root, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".test.tsx"))
    .map((f) => join(root, f))
    .filter((suite) => {
      const shim = suite.replace(/\.tsx$/, ".ts");
      return !(
        existsSync(shim) &&
        readFileSync(shim, "utf8")
          .split("\n")
          .includes(`import "./${basename(suite)}";`)
      );
    });
}

test("every .test.tsx suite is run by npm test through a .test.ts shim", () => {
  assert.deepEqual(roots.flatMap(undiscovered), []);
});
