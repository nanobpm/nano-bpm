#!/usr/bin/env node
// Observe the camunda.security.* defaults of a RUNNING Camunda
// (https://github.com/nanobpm/nano-bpm/issues/2707) and compare them with
// camunda-security-defaults.json, the source of the table in
// docs/camunda-compatibility.md.
//
//   formal/parity/identity/start-camunda.sh          # exposes /actuator/configprops on :9600
//   node formal/parity/identity/observe-defaults.mjs [--management http://localhost:9600] [--update]
//
// Exits 1 when an observed value differs from the recorded one (a Camunda
// default changed, or the record is wrong). --update rewrites the JSON with the
// observed values and stamps `observed` with CAMUNDA_IMAGE (commit the diff and
// update the docs table, which identity.test.mjs checks).
import { readFileSync, writeFileSync } from 'node:fs';
import { parseArgs } from 'node:util';

import { isEntryPoint } from './lib.mjs';

const FILE = new URL('./camunda-security-defaults.json', import.meta.url);

/** Flattens Spring Boot `/actuator/configprops` into `{ 'prefix.path': value }`. */
export function flattenConfigprops(body) {
  const out = {};
  const walk = (prefix, value) => {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      for (const [k, v] of Object.entries(value)) walk(`${prefix}.${k}`, v);
    } else {
      out[prefix] = value;
    }
  };
  for (const ctx of Object.values(body?.contexts ?? {})) {
    for (const bean of Object.values(ctx.beans ?? {})) {
      if (typeof bean.prefix === 'string' && bean.prefix.startsWith('camunda.security')) {
        walk(bean.prefix, bean.properties ?? {});
      }
    }
  }
  return out;
}

/** Compares recorded defaults with observed values: `[{ key, recorded, observed }]`. */
export function compareDefaults(recorded, observed) {
  const out = [];
  for (const d of recorded) {
    // An unset (null) Java field is omitted by configprops.
    const actual = d.key in observed ? observed[d.key] : null;
    if (JSON.stringify(actual) !== JSON.stringify(d.value)) out.push({ key: d.key, recorded: d.value, observed: actual });
  }
  return out;
}

if (isEntryPoint(import.meta.url)) {
  const { values } = parseArgs({
    options: { management: { type: 'string', default: 'http://localhost:9600' }, update: { type: 'boolean', default: false } },
  });
  const res = await fetch(`${values.management.replace(/\/$/, '')}/actuator/configprops`);
  if (!res.ok) {
    console.error(`configprops: HTTP ${res.status}`);
    process.exit(2);
  }
  const observed = flattenConfigprops(await res.json());
  const record = JSON.parse(readFileSync(FILE, 'utf8'));
  const drift = compareDefaults(record.defaults, observed);
  for (const d of record.defaults) {
    const actual = d.key in observed ? observed[d.key] : null;
    console.log(`${d.key} = ${JSON.stringify(actual)}`);
  }
  if (values.update) {
    const image = process.env.CAMUNDA_IMAGE ?? 'unknown';
    for (const d of record.defaults) {
      d.value = d.key in observed ? observed[d.key] : null;
      d.observed = image;
    }
    writeFileSync(FILE, `${JSON.stringify(record, null, 2)}\n`);
  }
  if (drift.length && !values.update) {
    console.error(`DRIFT: ${JSON.stringify(drift, null, 2)}`);
    process.exit(1);
  }
}
