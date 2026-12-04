// Static guard for the live Camunda container config (#2446): the runner pins
// the controlled clock near the epoch, while the RDBMS history cleanup expires
// history against the WALL clock. Unless the history TTL spans (wall clock -
// epoch), every completed run's data is deleted on the next cleanup tick and
// query-side observations read missing variables.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const script = readFileSync(fileURLToPath(new URL("./start-camunda.sh", import.meta.url)), "utf8");

// Value of `-e NAME=value` in the docker run, resolving one `$var` from `var=value`.
function envValue(name) {
  const m = new RegExp(`-e '?${name}=("?)([^"'\\s]+)\\1`).exec(script);
  if (!m) return undefined;
  const v = m[2];
  const ref = /^\$\{?(\w+)\}?$/.exec(v);
  if (!ref) return v;
  const def = new RegExp(`^${ref[1]}=(\\S+)$`, "m").exec(script);
  return def?.[1];
}

function days(iso) {
  const m = /^P(\d+)D$/.exec(iso ?? "");
  return m ? Number(m[1]) : undefined;
}

test("the controlled clock is on (the reason the history TTL must be huge)", () => {
  assert.equal(envValue("CAMUNDA_SYSTEM_CLOCK_CONTROLLED"), "true");
});

const H = "CAMUNDA_DATA_SECONDARYSTORAGE_RDBMS_HISTORY_";

// The history settings are camelCase Java fields (RdbmsHistory.defaultHistoryTTL,
// ...). Spring binds an env var to one only as the field name uppercased with no
// inner underscores; `HISTORY_DEFAULT_HISTORY_TTL` binds to nothing and is
// silently ignored (#2446 shipped exactly that). Fail on any such name.
test("every RDBMS history env var uses the bindable (no inner underscore) form", () => {
  const names = [...script.matchAll(/-e '?(CAMUNDA_DATA_SECONDARY_?STORAGE_RDBMS_HISTORY_\w+)=/g)].map((m) => m[1]);
  assert.ok(names.length > 0, "no RDBMS history env vars found");
  for (const n of names) {
    assert.ok(n.startsWith(H), `${n} must start with ${H}`);
    assert.match(n.slice(H.length), /^[A-Z]+$/, `${n}: the field segment must have no underscores`);
  }
});

for (const ttl of [
  "DEFAULTHISTORYTTL",
  "DECISIONINSTANCETTL",
  "DEFAULTBATCHOPERATIONHISTORYTTL",
  "BATCHOPERATIONCANCELPROCESSINSTANCEHISTORYTTL",
  "BATCHOPERATIONMIGRATEPROCESSINSTANCEHISTORYTTL",
  "BATCHOPERATIONMODIFYPROCESSINSTANCEHISTORYTTL",
  "BATCHOPERATIONRESOLVEINCIDENTHISTORYTTL",
]) {
  test(`RDBMS history ${ttl} outlives a clock pinned at the epoch`, () => {
    const v = envValue(`${H}${ttl}`);
    const d = days(v);
    assert.ok(d != null, `${ttl} must be set as P<n>D, got ${JSON.stringify(v)}`);
    // Since the epoch, with 10 years of headroom.
    const needed = Math.ceil(Date.now() / 86_400_000) + 10 * 366;
    assert.ok(d >= needed, `${ttl}=${v} is shorter than ${needed} days`);
  });
}

test("the history cleanup runs every 1-2 s, so a TTL regression fails every run", () => {
  assert.equal(envValue(`${H}MINHISTORYCLEANUPINTERVAL`), "PT1S");
  // The exporter rejects max <= min at startup (ExporterConfiguration.validate).
  assert.equal(envValue(`${H}MAXHISTORYCLEANUPINTERVAL`), "PT2S");
});
