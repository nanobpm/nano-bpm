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

for (const ttl of ["DEFAULT_HISTORY_TTL", "DECISION_INSTANCE_TTL", "DEFAULT_BATCH_OPERATION_HISTORY_TTL"]) {
  test(`RDBMS history ${ttl} outlives a clock pinned at the epoch`, () => {
    const v = envValue(`CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_HISTORY_${ttl}`);
    const d = days(v);
    assert.ok(d != null, `${ttl} must be set as P<n>D, got ${JSON.stringify(v)}`);
    // Since the epoch, with 10 years of headroom.
    const needed = Math.ceil(Date.now() / 86_400_000) + 10 * 366;
    assert.ok(d >= needed, `${ttl}=${v} is shorter than ${needed} days`);
  });
}

test("the history cleanup runs every second, so a TTL regression fails every run", () => {
  assert.equal(envValue("CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_HISTORY_MIN_HISTORY_CLEANUP_INTERVAL"), "PT1S");
  assert.equal(envValue("CAMUNDA_DATA_SECONDARY_STORAGE_RDBMS_HISTORY_MAX_HISTORY_CLEANUP_INTERVAL"), "PT1S");
});
