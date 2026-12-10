// Guard (#2706): every handwritten call to this gateway's own API goes through
// `consoleFetch`, so a session that ended returns the browser to the login
// page from any caller, not only the generated client. A bare `fetch` to
// `/console/api` or `/v2` would silently show an error instead.
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const SRC = join(import.meta.dirname, "..");
// Any bare `fetch(` whose argument names this API anywhere (a literal, a
// template with an origin prefix, ...), or that passes a variable: a variable
// URL cannot be proven cross-origin here, so it needs an allow-listed reason.
const BARE_API = /(?<![\w.])fetch\(.*(\/console\/api|\/v2(\/|\b))/;
const BARE_VAR = /(?<![\w.])fetch\(\s*[A-Za-z_$]/;
const ALLOW = "consoleFetch-guard: cross-origin";

function offending(line: string, prev: string, next = ""): boolean {
  // A call often wraps its URL onto the next line, so read the pair.
  if (BARE_API.test(`${line} ${/fetch\(\s*$/.test(line) ? next.trim() : ""}`)) {
    return true;
  }
  return BARE_VAR.test(line) && !line.includes(ALLOW) && !prev.includes(ALLOW);
}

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
        .flatMap((line, i, all) =>
          offending(line, all[i - 1] ?? "", all[i + 1] ?? "")
            ? [`${p}:${i + 1}`]
            : [],
        ),
    );
    assert.deepEqual(offenders, []);
  });

  it("flags the shapes it is meant to catch", () => {
    for (const bad of [
      'fetch("/console/api/x")',
      "fetch(`${currentOrigin()}/console/api/instances`)",
      "fetch(normalisedPath, init)",
      "fetch(`${base}/v2/process-definitions`)",
    ]) {
      assert.ok(offending(bad, ""), bad);
    }
    assert.ok(offending("fetch(", "", "`${o}/console/api/instances`,"));
    assert.ok(!offending('consoleFetch("/console/api/x")', ""));
    assert.ok(!offending(`fetch(proxyPath) // ${ALLOW}`, ""));
  });
});
