// Guards the workforce page's "Post-quantum encrypted" callout against claiming
// more than the Nano server ships. The README section it links to is the
// single source of truth: the anchor must resolve, and every setting the
// callout names must be documented there. Until the post-quantum TLS change
// (#2451) is on main, this test fails, so the claim cannot go live early.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { buildSite } from "./test-build.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const readme = readFileSync(join(here, "..", "README.md"), "utf8");

// GitHub's heading-anchor slug: lowercase, drop punctuation, spaces -> hyphens.
function slug(heading) {
  return heading.trim().toLowerCase().replace(/[^\p{L}\p{N} _-]/gu, "").replace(/ /g, "-");
}

test("the post-quantum callout links to a README section that exists", () => {
  const html = buildSite()("workforce/index.html");
  const callout = html.match(/<p class="pq-callout"[\s\S]*?<\/p>/);
  assert.ok(callout, "the workforce page renders the post-quantum callout");
  const link = callout[0].match(/href="https:\/\/github\.com\/nanobpm\/nano-bpm#([^"]+)"/);
  assert.ok(link, "the callout links to the nano-bpm README");
  const anchors = [...readme.matchAll(/^#{1,6} (.+)$/gm)].map((m) => slug(m[1]));
  assert.ok(anchors.includes(link[1]), `README has a heading for #${link[1]}`);
});

test("every setting the callout names is documented in the README", () => {
  const html = buildSite()("workforce/index.html");
  const callout = html.match(/<p class="pq-callout"[\s\S]*?<\/p>/)[0];
  const vars = [...callout.matchAll(/<code>([A-Z0-9_]+)=([a-z]+)<\/code>/g)];
  assert.ok(vars.length > 0, "the callout names its policy setting");
  for (const [, name, value] of vars) {
    assert.ok(readme.includes(name), `README documents ${name}`);
    assert.ok(new RegExp(`${name}=[^\\n]*\\b${value}\\b`).test(readme), `README documents ${name}=${value}`);
  }
  assert.ok(readme.includes("X25519MLKEM768"), "README names the hybrid group the callout claims");
});

test("the callout's ML-DSA claim is backed by the README (#2454)", () => {
  const html = buildSite()("workforce/index.html");
  const callout = html.match(/<p class="pq-callout"[\s\S]*?<\/p>/)[0].replace(/\s+/g, " ");
  assert.match(callout, /ML-DSA-65/, "the callout names the signature algorithm");
  assert.match(callout, /public API listener stays classical/, "and scopes it to cluster peers");
  assert.match(callout, /opt in/, "ML-DSA is opt-in: the default is ecdsa-p384 for rolling upgrades");
  assert.ok(readme.includes("ML-DSA-65"), "README documents ML-DSA-65");
  assert.doesNotMatch(readme, /ML-DSA\) are not in use/, "README no longer says ML-DSA is unused");
});

test("the callout does not claim post-quantum protection unconditionally", () => {
  // The default policy is `prefer`, which falls back to classical groups
  // for classical-only peers; the copy must say so and not claim every connection.
  const html = buildSite()("workforce/index.html");
  const callout = html.match(/<p class="pq-callout"[\s\S]*?<\/p>/)[0].replace(/\s+/g, " ");
  assert.doesNotMatch(callout, /\b(every|all)\b[^.]*\bconnection/i, "no unconditional 'every connection' claim");
  assert.match(callout, /classical/i, "names the classical fallback");
  assert.match(callout, /fallback/i, "says require refuses the fallback");
  assert.ok(/default `prefer`[^|]*fallback/i.test(readme), "README documents prefer's fallback");
});
