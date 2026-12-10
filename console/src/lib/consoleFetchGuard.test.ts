// Guard (#2706): every handwritten call to this gateway's own API goes through
// `consoleFetch`, so a session that ended returns the browser to the login
// page from any caller, not only the generated client. A bare `fetch` to
// `/console/api` or `/v2` would silently show an error instead.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const SRC = join(import.meta.dirname, "..");
const BARE = /(?<![\w.])fetch\(\s*[`"'](\/console\/api|\/v2\/)/;

function sources(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) return name === "gen" ? [] : sources(p);
    return /\.(ts|tsx)$/.test(name) && !/\.test\.tsx?$/.test(name) ? [p] : [];
  });
}

describe("handwritten API calls (#2706)", () => {
  it("never bare-fetch this gateway's API", () => {
    const offenders = sources(SRC).flatMap((p) =>
      readFileSync(p, "utf8")
        .split("\n")
        .flatMap((line, i) => (BARE.test(line) ? [`${p}:${i + 1}`] : [])),
    );
    assert.deepEqual(offenders, []);
  });
});
