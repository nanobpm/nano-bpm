#!/usr/bin/env node
// FORKED FROM camunda/sdk-infra — .github/scripts/security-gate.mjs
//   upstream: https://github.com/camunda/sdk-infra/blob/be7dff4a340a41241f960f028d469fa03b21c358/.github/scripts/security-gate.mjs
//   commit:   be7dff4a340a41241f960f028d469fa03b21c358
// The pinned commit is recorded once, in scripts/security-gate-upstream.json;
// scripts/security-gate-upstream.test.mjs fails if this header drifts from it,
// and .github/workflows/security-gate-upstream-drift.yml reports upstream
// changes weekly. Why a fork: docs/adr/0069-security-gate-fork.md.
// Intentional changes from upstream:
//   1. Drives .github/workflows/security-gate.yml (this repo), not
//      sdk-security-gate.yml; the workflow loads this file from our checkout.
//   2. `infra: true` (fail open) is narrowed to GitHub outages only: HTTP 5xx,
//      429, timeouts and network failures (isOutage below), plus a collect job
//      that never completed. Upstream also failed open on Vault, App token and
//      any other API error. A token mint failure or a 401/403/404 means our
//      own credentials or App permissions are wrong: that is a configuration
//      error and blocks in enforce mode (warns in report mode).
//   3. The summary names the fail-open class "GitHub outage".
//   4. Out-of-order analyses (#2684). When the newest analysis of a category
//      is for an ANCESTOR of the commit (CodeQL analysed two pushes at once and
//      the parent's finished last), the ref has not "moved on": the commit's
//      own analysis exists, it just is not what the ref's alerts reflect.
//      Upstream reports "moved on" and blocks until the next push. We instead
//      read that category's results from the commit's own analysis (SARIF of
//      GET /code-scanning/analyses/{id}) and add them to the ref's alerts, so
//      nothing new in the commit is missed (a superset; it can only block more).
//   5. Superseded runs (upstream be7dff4): movedPast's `others` excludes
//      ancestors, so `resolveMoved` handles only a ref that moved on to a
//      non-ancestor (superseded when it is a descendant on a push run). Upstream's
//      fallback for "every newest analysis is of an ancestor" (pass on the
//      ancestor's alerts with a warning, findings new in the commit unchecked)
//      is declined: change 4 already reads the commit's own results there.
//      A superseded resolution is checked before change 4's SARIF reads, since
//      a superseded run gates nothing.
//   6. sarifAlerts fails closed (#2837): a result whose rule references
//      (index, id, guid) are missing, invalid, or name different rules is
//      rated critical, never unrated.
//
// Decision logic for .github/workflows/security-gate.yml.
//
// Two subcommands, both configured through environment variables:
//
//   code-scanning  Wait for code scanning to analyse the commit being
//                  published, then list the open alerts on the ref. Writes a
//                  result object to $OUTPUT. Never exits non-zero for an API
//                  failure; that is recorded in the result so `evaluate` can
//                  apply the mode (report vs enforce) to it.
//
//   evaluate       Combine the per-type results, apply the threshold, mode
//                  and override, write the run summary, and exit 1 when the
//                  release must be blocked.
//
// A result object has the shape
//   { status: "ok" | "missing" | "skipped" | "error", infra?, message?, alerts: [...] }
// where `missing` means the feature has no data for the ref (for example code
// scanning was never run on it) and `skipped` means the gate chose not to look.
// `infra: true` marks an error caused by a GitHub outage (5xx, 429, a timeout,
// a network failure, or the collect job's runner never completing). Only those
// fail open: the type is reported as not checked and does not block. Every
// other error, including a token that could not be minted, blocks in enforce
// mode.
//
// Zero dependencies: only Node built-ins and the `gh` CLI.

import { spawnSync } from "node:child_process";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";

export const ALERT_TYPES = ["code-scanning", "dependabot", "secret-scanning"];
export const SEVERITIES = ["low", "medium", "high", "critical"];
export const MODES = ["enforce", "report"];
export const MISSING_POLICIES = ["fail", "warn", "pass"];
export const DEPENDABOT_SCOPES = ["runtime", "development"];
export const MAX_OVERRIDE_DAYS = 30;
// Stays under the gate job's fixed timeout-minutes; expressions cannot do
// arithmetic, so the timeout cannot be derived from the input.
export const MAX_WAIT_MINUTES = 45;
// Extra time collection may spend past the wait on the remaining requests
// (alerts, the recheck). Past `waitMinutes + COLLECT_GRACE_MINUTES` no new
// request starts, so even with one request in flight (GH_CALL_TIMEOUT_MS) the
// collect step ends well inside the job's 60 minutes and Evaluate still runs.
export const COLLECT_GRACE_MINUTES = 8;

const TYPE_LABELS = {
  "code-scanning": "Code scanning",
  dependabot: "Dependabot",
  "secret-scanning": "Secret scanning",
};

export function normalizeRef(ref) {
  const trimmed = (ref ?? "").trim();
  if (!trimmed) return "";
  return trimmed.startsWith("refs/") ? trimmed : `refs/heads/${trimmed}`;
}

/** Parses a comma/space/newline separated list. Returns { types, unknown }. */
/** Parses `dependabot-scopes`, the dependency scopes whose alerts can block. */
export function parseDependabotScopes(value) {
  const items = (value ?? "")
    .split(/[\s,]+/)
    .map((s) => s.trim().toLowerCase())
    .filter(Boolean);
  return {
    scopes: DEPENDABOT_SCOPES.filter((s) => items.includes(s)),
    unknown: items.filter((s) => !DEPENDABOT_SCOPES.includes(s)),
  };
}

/**
 * A Dependabot alert's scope as the gate counts it. Anything but an explicit
 * `development` counts as runtime, so a missing or new scope value still
 * blocks.
 */
export function alertScope(alert) {
  return alert.scope === "development" ? "development" : "runtime";
}

export function parseAlertTypes(value) {
  const items = (value ?? "")
    .split(/[\s,]+/)
    .map((s) => s.trim().toLowerCase())
    .filter(Boolean);
  const types = ALERT_TYPES.filter((t) => items.includes(t));
  const unknown = items.filter((t) => !ALERT_TYPES.includes(t));
  return { types, unknown };
}

function parseIsoDate(value) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return null;
  const date = new Date(`${value}T00:00:00Z`);
  // Out-of-range parts such as month 13 give an Invalid Date, whose
  // toISOString() throws.
  if (Number.isNaN(date.getTime())) return null;
  // Rejects calendar-invalid dates such as 2026-02-30, which Date rolls over.
  return date.toISOString().slice(0, 10) === value ? date : null;
}

/**
 * Validates the override pair. `today` is a YYYY-MM-DD string (UTC).
 * Returns { active, configured, problem? }. An override is active only when
 * both a reason and an expiry are given and the expiry is today or later but
 * no more than MAX_OVERRIDE_DAYS ahead.
 */
export function checkOverride({ reason, expires, today }) {
  const r = (reason ?? "").trim();
  const e = (expires ?? "").trim();
  if (!r && !e) return { active: false, configured: false };

  const fail = (problem) => ({ active: false, configured: true, problem });
  if (!r) return fail("SECURITY_GATE_OVERRIDE_EXPIRES is set but SECURITY_GATE_OVERRIDE_REASON is empty; the override needs a reason.");
  if (!e) return fail("SECURITY_GATE_OVERRIDE_REASON is set but SECURITY_GATE_OVERRIDE_EXPIRES is empty; the override needs an expiry (YYYY-MM-DD).");

  const expiry = parseIsoDate(e);
  if (!expiry) return fail(`SECURITY_GATE_OVERRIDE_EXPIRES '${e}' is not a valid YYYY-MM-DD date.`);
  const now = parseIsoDate(today);
  const days = Math.round((expiry - now) / 86_400_000);
  if (days < 0) return fail(`The security gate override expired on ${e}. Remove SECURITY_GATE_OVERRIDE_REASON and SECURITY_GATE_OVERRIDE_EXPIRES, or extend the expiry.`);
  if (days > MAX_OVERRIDE_DAYS) return fail(`SECURITY_GATE_OVERRIDE_EXPIRES '${e}' is more than ${MAX_OVERRIDE_DAYS} days away; overrides are for short-lived hotfixes.`);

  return { active: true, configured: true, reason: r, expires: e };
}

const analysisKey = (a) => `${a.tool?.name ?? "unknown"}|${a.category ?? ""}`;
const createdAt = (a) => Date.parse(a.created_at);
// No analysis of a commit can predate the commit; this allows for committer
// clocks running ahead of GitHub's.
const CLOCK_SKEW_MS = 60 * 60_000;
// The single "newer analysis" order: created_at, ties broken by id. Every
// "newest analysis" selection must use it so input order never decides.
const isNewer = (a, prev) => !prev
  || createdAt(a) > createdAt(prev)
  || (createdAt(a) === createdAt(prev) && (a.id ?? 0) > (prev.id ?? 0));

/**
 * Decides whether code scanning has analysed `sha` with every tool/category
 * that analysed any of `ancestors` (SHAs of sha's history, newest first) in
 * the window. The baseline is the nearest ancestor with any analysis. Ancestry, not timing, picks it, so a newer
 * commit whose scan happened to finish first cannot stand in for it. With no
 * analysed ancestor, every category seen is required (fails closed).
 * `analyses` comes from GET /code-scanning/analyses?ref=... (any order).
 * Only the newest analysis of each tool/category on `sha` counts; one with
 * an `error` is a failure, never coverage.
 */
export function analysisCoverage(analyses, sha, ancestors) {
  const mine = analyses.filter((a) => a.commit_sha === sha);
  const analysed = new Set(analyses.map((a) => a.commit_sha));
  const baselineSha = ancestors.find((c) => c !== sha && analysed.has(c));

  // Only the newest analysis of each tool/category counts: a rerun that
  // failed after an earlier success is a failure, and a successful rerun
  // after a failure is coverage. Ties on created_at fall back to the id.
  const newest = new Map();
  for (const a of mine) {
    const k = analysisKey(a);
    if (isNewer(a, newest.get(k))) newest.set(k, a);
  }
  const present = new Set();
  const failures = new Map();
  for (const [k, a] of newest) {
    if (a.error) failures.set(k, a.error);
    else present.add(k);
  }
  // Every category that analysed any ancestor is required, not only the
  // nearest analysed one: a partially analysed baseline (say JavaScript only)
  // must not drop a category (Rust) an older ancestor proves is scanned.
  const history = new Set(ancestors.filter((c) => c !== sha));
  const expected = new Set(
    (baselineSha ? analyses.filter((a) => history.has(a.commit_sha)) : analyses).map(analysisKey),
  );
  for (const k of [...present, ...failures.keys()]) expected.add(k);
  const missing = [...expected].filter((k) => !present.has(k));
  return {
    hasAny: analyses.length > 0,
    baselineSha,
    present: [...present],
    expected: [...expected],
    missing,
    failed: [...failures].map(([k, error]) => `${k}: ${error}`),
    complete: present.size > 0 && missing.length === 0,
  };
}

/**
 * Whether a newest-first window of analyses provably holds everything needed.
 * No analysis of a commit predates the commit, so a window reaching back past
 * `notBefore` holds every analysis of `sha`, and one reaching back past the
 * committer date of every ancestor holds all of their analyses. That is the
 * whole supplied history (HISTORY_DEPTH ancestors), not just up to the nearest analysed ancestor:
 * `analysisCoverage` requires every category any ancestor had, so a category
 * only an older ancestor ran must be read too. `ancestors` is sha's history,
 * newest first, as `{ sha, date }` (epoch ms).
 */
export function windowIsSufficient(analyses, sha, notBefore, ancestors) {
  if (!analyses.length) return false;
  const oldest = Math.min(...analyses.map(createdAt));
  if (!(oldest < notBefore)) return false;
  const analysed = new Set(analyses.map((a) => a.commit_sha));
  const baseline = ancestors.findIndex((c) => analysed.has(c.sha));
  if (baseline < 0) return false;
  const bound = Math.min(...ancestors.map((c) => c.date)) - CLOCK_SKEW_MS;
  // A missing date makes the bound NaN: keep paging, and fail closed at the cap.
  return oldest < bound;
}

/**
 * For each of `keys`, the newest successful analysis in `analyses`. Alerts
 * listed by ref reflect exactly these. Returns the first key whose newest
 * analysis is for a commit other than `sha` and not one of its `ancestors`
 * (`moved`), every such commit (`others`), the keys with no successful
 * analysis in the window (`unresolved`), and `behind`: keys whose newest analysis is for an ancestor
 * of `sha` (analyses finished out of order), each with `sha`'s own newest
 * successful analysis of that key (`own`, null when there is none).
 */
export function movedPast(analyses, sha, keys, ancestors = []) {
  const newest = new Map();
  for (const a of analyses) {
    if (a.error) continue;
    const k = analysisKey(a);
    if (isNewer(a, newest.get(k))) newest.set(k, a);
  }
  const unresolved = keys.filter((k) => !newest.has(k));
  const history = new Set(ancestors.filter((c) => c !== sha));
  const others = [...new Set(keys.map((k) => newest.get(k)?.commit_sha)
    .filter((c) => c && c !== sha && !history.has(c)))];
  const behind = [];
  for (const key of keys) {
    const a = newest.get(key);
    if (!a || !history.has(a.commit_sha)) continue;
    let own = null;
    for (const b of analyses) {
      if (!b.error && b.commit_sha === sha && analysisKey(b) === key && isNewer(b, own)) own = b;
    }
    behind.push({ key, own });
  }
  return { moved: others[0] ?? null, others, unresolved, behind };
}

/** GitHub's mapping of a numeric `security-severity` to a level. */
export function severityLevel(score) {
  const n = Number(score);
  if (score === undefined || score === null || score === "" || !Number.isFinite(n) || n <= 0) return null;
  if (n >= 9) return "critical";
  if (n >= 7) return "high";
  if (n >= 4) return "medium";
  return "low";
}

/**
 * Resolves a SARIF result's rule within `component` (falling back to
 * `extensions` for an unscoped id or guid the component lacks). `resolved` is
 * false when no reference is given, any given reference does not resolve, or
 * the references name different rules. A `ruleIndex` of -1 is SARIF's
 * "absent" default, not a reference.
 */
function resolveSarifRule(res, component, extensions) {
  const rules = component?.rules ?? [];
  // Every alias is a reference in its own right: `ruleIndex` and `rule.index`,
  // `ruleId` and `rule.id` are each checked, never one in place of the other,
  // so a nested reference to a critical rule cannot hide behind a top-level one.
  const indexes = [res.ruleIndex, res.rule?.index].filter((i) => i !== undefined && i !== -1);
  const ids = [res.ruleId, res.rule?.id].filter((i) => i !== undefined);
  const id = ids[0];
  const guid = res.rule?.guid;
  const found = [];
  let ok = Boolean(component);
  for (const rawIndex of indexes) {
    const rule = Number.isInteger(rawIndex) && rawIndex >= 0 ? rules[rawIndex] : undefined;
    if (rule) found.push(rule);
    else ok = false;
  }
  const lookup = (field, value) => {
    let rule = rules.find((r) => r?.[field] === value);
    for (const e of extensions) {
      if (rule) break;
      rule = (e?.rules ?? []).find((r) => r?.[field] === value);
    }
    if (rule) found.push(rule);
    else ok = false;
  };
  for (const each of ids) lookup("id", each);
  if (guid !== undefined) lookup("guid", guid);
  const rule = found[0];
  const resolved = ok && found.length > 0 && found.every((r) => r === rule);
  return { rule, id: id ?? rule?.id, resolved };
}

/**
 * Alerts for the unsuppressed results of a SARIF log (one analysis), in the
 * shape collectCodeScanning returns. Severity comes from the rule's
 * `security-severity` property. A result names its rule by `ruleIndex` /
 * `rule.index` and/or by id, scoped to `rule.toolComponent` (an extension, by
 * index or name) or else the driver; the rule is resolved in that component
 * only, so an extension rule never inherits a driver rule's severity.
 * Every reference given (index, id, guid) must resolve, and to the same rule;
 * otherwise the result fails closed as critical (#2837): an unresolved or
 * conflicting reference must never read as an unrated (non-blocking) rule.
 */
export function sarifAlerts(sarif, url, number = null) {
  const alerts = [];
  for (const run of sarif?.runs ?? []) {
    const driver = run.tool?.driver;
    const extensions = run.tool?.extensions ?? [];
    for (const res of run.results ?? []) {
      if ((res.suppressions ?? []).length) continue;
      const tc = res.rule?.toolComponent;
      let component = driver;
      if (tc) {
        component = Number.isInteger(tc.index) && tc.index >= 0 ? extensions[tc.index]
          : extensions.find((e) => e?.name === tc.name) ?? (driver?.name === tc.name ? driver : undefined);
      }
      const { rule, id, resolved } = resolveSarifRule(res, tc ? component : driver, tc ? [] : extensions);
      alerts.push({
        number,
        // A reference that does not resolve to exactly one rule fails closed.
        severity: resolved ? severityLevel(rule?.properties?.["security-severity"]) : "critical",
        rule: id,
        path: res.locations?.[0]?.physicalLocation?.artifactLocation?.uri,
        url,
        // The code scanning alert this result belongs to (#4146), when the
        // analysis SARIF carries it: the stable identity for dismissals.
        alertNumber: Number.isInteger(res.properties?.["github/alertNumber"]) ? res.properties["github/alertNumber"] : null,
      });
    }
  }
  return alerts;
}

/**
 * The tool/categories whose newest successful analysis of `sha` in `after`
 * is absent from `before`: an analysis that completed in between, so alerts
 * listed in between may not reflect it.
 */
export function analysesChanged(before, after, sha) {
  // Identify an analysis by id, falling back to its category and time.
  const identity = (a) => `${a.id ?? ""}|${analysisKey(a)}|${a.created_at}`;
  const seen = new Set(before.map(identity));
  const changed = new Set();
  for (const a of after) {
    if (a.commit_sha === sha && !a.error && !seen.has(identity(a))) changed.add(analysisKey(a));
  }
  return [...changed];
}

/**
 * Whether a failed `gh api` call is a GitHub outage (fails open) rather than
 * our own misconfiguration (fails closed). `res` is { status, message } as
 * returned by the gh helper: `status` is the HTTP status, or null when no
 * response arrived.
 */
// Shared with api_error in .github/workflows/security-gate.yml (grep -iE);
// security-gate.test.mjs pins the two copies equal.
export const OUTAGE_PATTERN = "time(d)? ?out|connection (reset|refused)|\\bEOF\\b|TLS handshake|no such host|i/o timeout|network is unreachable";
const OUTAGE_RE = new RegExp(OUTAGE_PATTERN, "i");

export function isOutage(res) {
  const status = res?.status ?? null;
  if (status !== null) return status >= 500 || status === 429;
  return OUTAGE_RE.test(res?.message ?? "");
}

function severityRank(severity) {
  return SEVERITIES.indexOf((severity ?? "").toLowerCase());
}

/** Splits a type's alerts into those at/above the threshold and the rest. */
export function classifyAlerts(type, alerts, threshold) {
  // Secret scanning alerts have no severity: every open one is a leaked credential.
  if (type === "secret-scanning") return { blocking: alerts, below: [], unrated: [] };
  const min = severityRank(threshold);
  const blocking = [];
  const below = [];
  const unrated = [];
  for (const alert of alerts) {
    const rank = severityRank(alert.severity);
    // Code scanning quality rules carry no security severity; they never block.
    if (rank < 0) unrated.push(alert);
    else if (rank >= min) blocking.push(alert);
    else below.push(alert);
  }
  return { blocking, below, unrated };
}

const MAX_FINDING_LENGTH = 200;

function describeAlert(type, alert) {
  if (type === "code-scanning") {
    // Results collected before these fields existed keep the short form.
    if (!alert.description && !alert.line && !alert.message) return [alert.rule, alert.path].filter(Boolean).join(" in ");
    const rule = alert.description ? `${alert.rule} (${alert.description})` : alert.rule;
    const where = alert.path ? ` at ${alert.path}${alert.line ? `:${alert.line}` : ""}` : "";
    let text = `${rule}${where}.`;
    if (alert.message) {
      const finding = alert.message.length > MAX_FINDING_LENGTH ? `${alert.message.slice(0, MAX_FINDING_LENGTH - 1)}…` : alert.message;
      text += ` ${finding}`;
    }
    const seen = Date.parse(alert.firstSeen);
    if (Number.isFinite(seen)) text += ` First seen ${new Date(seen).toISOString().slice(0, 16).replace("T", " ")} UTC.`;
    return text;
  }
  if (type === "dependabot") {
    const pkg = [alert.ecosystem, alert.package].filter(Boolean).join(":");
    return [pkg, alert.ghsa, alert.manifest && `(${alert.manifest})`].filter(Boolean).join(" ");
  }
  return alert.secretType ?? "secret";
}

const cell = (s) => String(s ?? "").replaceAll("|", "\\|").replaceAll("\n", " ");

/**
 * Applies the gate's policy. `config` holds the workflow inputs; `results`
 * maps each alert type to a result object (or undefined when it never
 * arrived). Returns { blocked, outcome, errors, warnings, blocking, summary }.
 */
export function evaluate(config, results) {
  const errors = [];
  const warnings = [];
  const rows = [];
  const blocking = [];
  const unchecked = [];
  const notes = [];
  let superseded = false;

  const mode = (config.mode ?? "").trim().toLowerCase();
  if (!MODES.includes(mode)) errors.push(`Unknown mode '${config.mode}'; expected one of ${MODES.join(", ")}.`);
  const threshold = (config.threshold ?? "").trim().toLowerCase();
  if (!SEVERITIES.includes(threshold)) errors.push(`Unknown severity-threshold '${config.threshold}'; expected one of ${SEVERITIES.join(", ")}.`);
  const onMissing = (config.onMissingCodeScanning ?? "").trim().toLowerCase();
  if (!MISSING_POLICIES.includes(onMissing)) errors.push(`Unknown on-missing-code-scanning '${config.onMissingCodeScanning}'; expected one of ${MISSING_POLICIES.join(", ")}.`);

  // Development-scope alerts are build and release tooling, not shipped code
  // (for example the copy of tar bundled inside npm, which no override can
  // reach). By default only runtime alerts block.
  const depScopes = parseDependabotScopes(config.dependabotScopes ?? "runtime");
  if (depScopes.unknown.length) errors.push(`Unknown dependabot-scopes: ${depScopes.unknown.join(", ")}. Expected any of ${DEPENDABOT_SCOPES.join(", ")}.`);
  if (!depScopes.scopes.length && !depScopes.unknown.length) errors.push("dependabot-scopes selects no scopes, so no Dependabot alert could block.");

  const { types, unknown } = parseAlertTypes(config.alertTypes);
  if (unknown.length) errors.push(`Unknown alert-types: ${unknown.join(", ")}. Expected any of ${ALERT_TYPES.join(", ")}.`);
  if (!types.length) errors.push("alert-types selects no alert types, so the gate would check nothing.");

  const override = checkOverride({ reason: config.overrideReason, expires: config.overrideExpires, today: config.today });
  if (override.problem) warnings.push(`Override ignored: ${override.problem}`);

  for (const type of types) {
    const label = TYPE_LABELS[type];
    const result = results[type];
    if (!result) {
      errors.push(`${label}: no result was collected, so its alerts could not be checked.`);
      rows.push([label, "error: no result"]);
      continue;
    }
    if (result.message && result.status === "ok") warnings.push(`${label}: ${result.message}`);
    if (result.status === "error" && result.infra) {
      unchecked.push(`${label}: ${result.message ?? "failed to read alerts"}`);
      rows.push([label, "not checked (GitHub outage)"]);
      continue;
    }
    if (result.status === "error") {
      errors.push(`${label}: ${result.message ?? "failed to read alerts"}`);
      rows.push([label, "error"]);
      continue;
    }
    if (result.status === "skipped") {
      warnings.push(`${label}: ${result.message ?? "skipped"}`);
      rows.push([label, "skipped"]);
      continue;
    }
    if (result.status === "superseded") {
      superseded = true;
      notes.push(`${label}: ${result.message ?? "superseded by a newer push"}`);
      rows.push([label, `superseded by ${(result.supersededBy ?? "a newer commit").slice(0, 12)} (not checked here)`]);
      continue;
    }
    if (result.status === "missing") {
      const msg = `${label}: ${result.message ?? "no data for this ref"}`;
      if (type === "code-scanning" && onMissing === "pass") rows.push([label, "not enabled (allowed)"]);
      else if (type === "code-scanning" && onMissing === "warn") {
        warnings.push(msg);
        rows.push([label, "not enabled (warning)"]);
      } else {
        errors.push(msg);
        rows.push([label, "not enabled"]);
      }
      continue;
    }
    let alerts = result.alerts ?? [];
    let excluded = [];
    if (type === "dependabot") {
      excluded = alerts.filter((a) => !depScopes.scopes.includes(alertScope(a)));
      alerts = alerts.filter((a) => depScopes.scopes.includes(alertScope(a)));
    }
    const split = classifyAlerts(type, alerts, threshold || "high");
    for (const alert of split.blocking) blocking.push({ type, ...alert });
    const parts = [`${split.blocking.length} blocking`];
    if (type !== "secret-scanning") parts.push(`${split.below.length} below threshold`);
    if (split.unrated.length) parts.push(`${split.unrated.length} without a security severity`);
    if (excluded.length) {
      const scopes = [...new Set(excluded.map(alertScope))].join(", ");
      parts.push(`${excluded.length} in ${scopes} scope (not blocking)`);
      const atThreshold = classifyAlerts(type, excluded, threshold || "high").blocking;
      if (atThreshold.length) {
        warnings.push(`Dependabot: ${atThreshold.length} alert(s) at or above ${threshold} only affect ${scopes} dependencies, so they do not block: ${atThreshold.map((a) => `#${a.number} ${describeAlert(type, a)}`).join("; ")}.`);
      }
    }
    rows.push([label, parts.join(", ")]);
  }

  const problems = blocking.length > 0 || errors.length > 0;
  let outcome;
  let blocked = false;
  if (!problems) outcome = superseded ? "superseded" : "passed";
  else if (override.active) outcome = "passed under override";
  else if (mode === "report") outcome = "passed in report mode";
  else {
    outcome = "blocked";
    blocked = true;
  }

  if (override.active && !problems) {
    warnings.push(`An override is set (expires ${override.expires}) but nothing needed it. Remove SECURITY_GATE_OVERRIDE_REASON and SECURITY_GATE_OVERRIDE_EXPIRES.`);
  }

  const lines = [];
  lines.push(`## Security gate: ${outcome}`);
  lines.push("");
  lines.push(`Ref \`${config.ref}\` at \`${(config.sha ?? "").slice(0, 12)}\`. Threshold: **${threshold}** and above. Mode: **${mode}**.`);
  lines.push("");
  if (override.active && problems) {
    lines.push(`> [!WARNING]`);
    lines.push(`> Released under override until ${override.expires}: ${cell(override.reason)}`);
    lines.push("");
  } else if (blocked) {
    lines.push(`> [!CAUTION]`);
    lines.push(`> This release is blocked. Fix or dismiss the alerts below, or set the \`SECURITY_GATE_OVERRIDE_REASON\` and \`SECURITY_GATE_OVERRIDE_EXPIRES\` repo variables for a hotfix.`);
    lines.push("");
  }
  if (superseded) {
    lines.push(`> [!NOTE]`);
    lines.push(`> A newer push to this branch supersedes this run: its release run gates and publishes the newer commit.`);
    lines.push("");
  }
  if (unchecked.length) {
    lines.push(`> [!WARNING]`);
    lines.push(`> Not every alert type could be checked because of a GitHub outage, so those alerts did not block. Check them by hand before relying on this release.`);
    lines.push("");
  }
  lines.push("| Check | Result |", "| --- | --- |");
  for (const [label, text] of rows) lines.push(`| ${label} | ${cell(text)} |`);
  lines.push("");
  if (blocking.length) {
    lines.push("### Blocking alerts", "", "| Type | Alert | Severity | Detail |", "| --- | --- | --- | --- |");
    for (const a of blocking) {
      const link = a.url ? `[#${a.number}](${a.url})` : `#${a.number}`;
      lines.push(`| ${TYPE_LABELS[a.type]} | ${link} | ${cell(a.severity ?? "n/a")} | ${cell(describeAlert(a.type, a))} |`);
    }
    lines.push("");
  }
  if (errors.length) {
    lines.push("### Errors", "", ...errors.map((e) => `- ${e}`), "");
  }
  if (unchecked.length) {
    lines.push("### Not checked (GitHub outage)", "", ...unchecked.map((u) => `- ${u}`), "");
  }
  if (notes.length) {
    lines.push("### Notes", "", ...notes.map((n) => `- ${n}`), "");
  }
  if (warnings.length) {
    lines.push("### Warnings", "", ...warnings.map((w) => `- ${w}`), "");
  }

  return { blocked, superseded, outcome, errors, warnings, notes, unchecked, blocking, summary: lines.join("\n") };
}

// --- gh API helpers -------------------------------------------------------

export const GH_CALL_TIMEOUT_MS = 60_000;

function gh(args) {
  const r = spawnSync("gh", ["api", ...args], {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    // Bound each request so a stalled API call surfaces as a timeout that
    // isOutage classifies, instead of hanging until the job timeout.
    timeout: GH_CALL_TIMEOUT_MS,
    killSignal: "SIGKILL",
  });
  if (r.status === 0) return { ok: true, data: JSON.parse(r.stdout || "null") };
  const status = Number(/HTTP (\d{3})/.exec(r.stderr ?? "")?.[1]) || null;
  if (r.error?.code === "ETIMEDOUT") {
    return { ok: false, status: null, message: `gh api timed out after ${GH_CALL_TIMEOUT_MS} ms` };
  }
  let message = (r.stderr ?? "").trim() || r.error?.message || "gh api failed";
  try {
    message = JSON.parse(r.stdout).message || message;
  } catch {
    // The body was not JSON; keep stderr.
  }
  return { ok: false, status, message };
}

/** Code scanning has nothing for this ref, as opposed to a real failure. */
function isMissing(res) {
  return (
    res.status === 404 ||
    (res.status === 403 && /not enabled|advanced security/i.test(res.message))
  );
}

/** No request may start once collection has used its whole budget; an outage. */
const budgetExhausted = () => ({
  ok: false,
  status: null,
  message: `collection timed out: its budget of the wait plus ${COLLECT_GRACE_MINUTES} minutes is used up`,
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export const MAX_ANALYSIS_PAGES = 10;

/**
 * How many ancestors of the commit form the history whose categories are
 * required. Bounded so the newest-first window that must cover their analyses
 * stays well inside MAX_ANALYSIS_PAGES even with many categories per commit
 * plus scheduled scans; a category unused for this many commits is retired.
 */
export const HISTORY_DEPTH = 20;

const ANALYSES_ORDER = "sort=created&direction=desc&per_page=100";

/**
 * Pages newest-first through the ref's analyses until `enough(all)` holds or
 * the pages run out. `truncated` means the page cap was hit first.
 */
function fetchAnalyses(api, repo, query, enough, overBudget = () => false) {
  const all = [];
  for (let page = 1; page <= MAX_ANALYSIS_PAGES; page++) {
    if (overBudget()) return { ...budgetExhausted(), data: all };
    const res = api([`repos/${repo}/code-scanning/analyses?${query}&${ANALYSES_ORDER}&page=${page}`]);
    // Keep the pages already read, so a failure they show still counts.
    if (!res.ok) return { ...res, data: all };
    const items = res.data ?? [];
    all.push(...items);
    if (items.length < 100 || enough(all)) return { ok: true, data: all };
  }
  return { ok: true, data: all, truncated: true };
}

export async function collectCodeScanning({ repo, ref, sha, waitMinutes, pollSeconds, runEvent, runRef, api = gh, wait = sleep, now = Date.now }) {
  const tagHint = ref.startsWith("refs/tags/")
    ? " Code scanning does not analyse tags; set the gate's `ref` input to the branch the tag was cut from."
    : "";
  const fail = (message) => ({ status: "error", message, alerts: [] });
  // Fails open only for a GitHub outage; anything else (401, 403, 404, a
  // missing token) is our configuration and blocks.
  const apiError = (res, message) => ({ status: "error", ...(isOutage(res) ? { infra: true } : {}), message, alerts: [] });
  const deadline = now() + waitMinutes * 60_000;
  const hardDeadline = deadline + COLLECT_GRACE_MINUTES * 60_000;
  const overBudget = () => now() >= hardDeadline;
  const query = `ref=${encodeURIComponent(ref)}`;

  // The commit's history, newest first: its ancestors pick the baseline, and
  // its date bounds how far back to page (no analysis of it can be older).
  const history = api([`repos/${repo}/commits?sha=${sha}&per_page=${HISTORY_DEPTH + 1}`]);
  if (!history.ok) return apiError(history, `reading the history of ${sha} failed: ${history.message}`);
  const commits = history.data ?? [];
  if (commits[0]?.sha !== sha) return fail(`could not read commit ${sha}.`);
  const ancestors = commits.slice(1, HISTORY_DEPTH + 1).map((c) => ({ sha: c.sha, date: Date.parse(c.commit?.committer?.date) }));
  const ancestorShas = ancestors.map((c) => c.sha);
  const committed = Date.parse(commits[0].commit?.committer?.date);
  const notBefore = Number.isFinite(committed) ? committed - CLOCK_SKEW_MS : -Infinity;

  // A failed analysis of the commit blocks whenever it is seen, including on
  // pages read before an API error that otherwise fails open.
  const failedIn = (analyses) => analysisCoverage(analyses ?? [], sha, ancestorShas).failed;
  const failedMessage = (failed) => `code scanning failed to analyse ${sha} (${failed.join("; ")}). Re-run the analysis, then re-run this release.`;

  let coverage;
  let collected = [];
  for (;;) {
    const res = fetchAnalyses(api, repo, query, (all) => windowIsSufficient(all, sha, notBefore, ancestors), overBudget);
    if (!res.ok) {
      if (isMissing(res)) return { status: "missing", message: `no code scanning analyses for ${ref} (${res.message}).${tagHint}`, alerts: [] };
      const seen = failedIn(res.data);
      if (seen.length) return fail(failedMessage(seen));
      return apiError(res, `listing analyses failed: ${res.message}`);
    }
    collected = res.data;
    coverage = analysisCoverage(res.data, sha, ancestorShas);
    if (!coverage.hasAny) return { status: "missing", message: `no code scanning analyses for ${ref}.${tagHint}`, alerts: [] };
    if (coverage.failed.length) return fail(failedMessage(coverage.failed));
    // Coverage computed from a window that hit the page cap is unproven.
    if (res.truncated) {
      return fail(`the latest ${MAX_ANALYSIS_PAGES * 100} code scanning analyses of ${ref} do not reach back far enough to prove which categories must analyse ${sha}, so its alerts cannot be checked.`);
    }
    if (coverage.complete) break;
    if (now() >= deadline) break;
    console.log(`Waiting for code scanning to analyse ${sha.slice(0, 12)}; outstanding: ${coverage.missing.join(", ")}`);
    await wait(pollSeconds * 1000);
  }

  let message;
  if (!coverage.complete) {
    const outstanding = coverage.missing.join(", ");
    // A late analysis is usually a CI outage, so fall back to the ref's latest
    // analysis rather than block every release until Actions recovers.
    message = waitMinutes > 0
      ? `code scanning did not finish analysing ${sha.slice(0, 12)} within ${waitMinutes} minutes (outstanding: ${outstanding}); alerts reflect the latest completed analysis of ${ref}, so findings new in this commit are not checked.`
      : `waiting is disabled and ${sha.slice(0, 12)} has not been analysed by ${outstanding}; alerts reflect the latest analysis of ${ref}.`;
  }

  const res = overBudget() ? budgetExhausted() : api(["--paginate", "--slurp", `repos/${repo}/code-scanning/alerts?${query}&state=open&per_page=100`]);
  if (!res.ok) {
    if (isMissing(res)) return { status: "missing", message: `no code scanning alerts for ${ref} (${res.message}).${tagHint}`, alerts: [] };
    return apiError(res, `listing alerts failed: ${res.message}`);
  }
  const alerts = (res.data ?? []).flat().map((a) => {
    const instance = a.most_recent_instance ?? {};
    // CodeQL repeats the finding once per flow path; one copy says it all.
    const message = [...new Set((instance.message?.text ?? "").split("\n").map((l) => l.trim()).filter(Boolean))].join(" ");
    const alert = {
      number: a.number,
      severity: a.rule?.security_severity_level ?? null,
      rule: a.rule?.id ?? a.rule?.name,
      url: a.html_url,
      description: a.rule?.description,
      path: instance.location?.path,
      line: instance.location?.start_line,
      message,
      firstSeen: a.created_at,
    };
    for (const k of Object.keys(alert)) if (alert[k] === undefined || alert[k] === "") delete alert[k];
    return alert;
  });

  // Re-read the analyses after listing alerts, over a window that provably
  // holds every analysis of the commit (as the wait does), so that:
  // - an analysis of the commit that failed late (for example the category
  //   that timed out) still blocks, even if no category completed;
  // - alerts listed by ref, which describe the newest analysis of each
  //   category, still describe the commit for every category that analysed it.
  //   A push that lands during collection is caught too.
  const after = fetchAnalyses(
    api, repo, query,
    (all) => windowIsSufficient(all, sha, notBefore, ancestors)
      && !movedPast(all, sha, [...new Set([...coverage.present, ...analysisCoverage(all, sha, ancestorShas).present])]).unresolved.length,
    overBudget,
  );
  // An analysis of the commit that completed between the wait and the recheck
  // may have changed the alerts after they were listed: fail closed. Applied to
  // complete and partial (pre-error) recheck pages alike.
  // Likewise, an ancestor's first analysis in a new category (say Rust) that
  // completed during collection makes that category required: if the commit
  // has not been analysed by it, its alerts were never checked, so fail closed
  // rather than pass without the warning the wait would have given.
  const staleAlerts = (data) => {
    const changed = analysesChanged(collected, data ?? [], sha);
    if (changed.length) {
      return fail(`code scanning finished a new analysis of ${sha.slice(0, 12)} (${changed.join(", ")}) while its alerts were being read, so they may be stale. Re-run this release.`);
    }
    const known = new Set([...coverage.expected, ...coverage.missing]);
    const added = analysisCoverage(data ?? [], sha, ancestorShas).missing.filter((k) => !known.has(k));
    return added.length
      ? fail(`code scanning started analysing ${added.join(", ")} while the alerts of ${sha.slice(0, 12)} were being read, and ${sha.slice(0, 12)} has not been analysed by it. Re-run this release.`)
      : null;
  };
  // Out of order (#2684): for each category whose newest analysis is of an
  // ancestor, the ref's alerts describe that ancestor, so add the commit's own
  // results read from its analysis. Fails closed when they cannot be read.
  // Shared by the complete recheck and the outage (partial) recheck.
  const readBehind = (behind) => {
    for (const { key, own: found } of behind) {
      // A recheck cut short (outage) may miss the commit's own analysis that
      // the wait already verified: fall back to the collected analyses.
      let own = found;
      if (!own?.id) {
        for (const b of collected) {
          if (!b.error && b.id && b.commit_sha === sha && analysisKey(b) === key && isNewer(b, own)) own = b;
        }
      }
      if (!own?.id) return fail(`the latest analysis of ${ref} for ${key} is of an ancestor of ${sha.slice(0, 12)}, and ${sha.slice(0, 12)}'s own analysis could not be identified, so its alerts cannot be checked.`);
      const sarif = overBudget() ? budgetExhausted() : api(["-H", "Accept: application/sarif+json", `repos/${repo}/code-scanning/analyses/${own.id}`]);
      if (!sarif.ok) {
        // Only an outage fails open, and then only this read: alerts already
        // collected still block, and the remaining checks still run.
        const text = `reading analysis ${own.id} (${key}) of ${sha.slice(0, 12)} failed: ${sarif.message}`;
        if (!isOutage(sarif)) return apiError(sarif, text);
        message = message ? `${message} Also, ${text}, so its own findings were not checked.` : `${text}, so its own findings were not checked.`;
        continue;
      }
      // The SARIF carries no dismissals (#4146): look each result's alert up
      // by its number and drop it only when that alert is dismissed. A result
      // without an alert number cannot be matched and still blocks; an alert
      // that cannot be read fails closed.
      const states = new Map();
      for (const a of sarifAlerts(sarif.data, `https://github.com/${repo}/security/code-scanning`, `analysis-${own.id}`)) {
        const { alertNumber, ...alert } = a;
        if (alertNumber !== null) {
          if (!states.has(alertNumber)) {
            const res = overBudget() ? budgetExhausted() : api([`repos/${repo}/code-scanning/alerts/${alertNumber}`]);
            // Always fail closed (never `infra`): an outage here would otherwise
            // clear alerts already known to block.
            if (!res.ok) return fail(`reading code scanning alert ${alertNumber} (${key}) of ${sha.slice(0, 12)} failed: ${res.message}, so its dismissal cannot be checked.`);
            states.set(alertNumber, res.data?.state);
          }
          if (states.get(alertNumber) === "dismissed") continue;
        }
        alerts.push(alert);
      }
      const text = `code scanning analysed ${key} out of order (an ancestor's analysis finished after ${sha.slice(0, 12)}'s), so its results were read from analysis ${own.id} of ${sha.slice(0, 12)}.`;
      message = message ? `${message} ${text}` : text;
    }
    return null;
  };
  const movedText = (moved) => `${ref} has moved on to ${moved.slice(0, 12)}, so its open alerts describe that commit rather than ${sha.slice(0, 12)}.`;
  // The ref moved on to a commit that is neither this one nor an ancestor
  // (ancestors are handled above: out of order, #2684). If it is a descendant
  // and this run is a push to that ref, the newer push's release run gates and
  // publishes it (and semantic-release does not publish from a commit behind
  // its branch), so this run is superseded. Anything else still fails closed.
  // Resolved over every expected category, not just those that analysed the
  // commit: after a timeout, a category that never did could have moved
  // anywhere. Any unresolved category fails closed.
  const resolveMoved = (data) => {
    const keys = [...new Set([...coverage.expected, ...analysisCoverage(data, sha, ancestorShas).expected])];
    const { others, unresolved } = movedPast(data, sha, keys, ancestorShas);
    if (unresolved.length || !others.length) return null;
    if (runEvent !== "push" || runRef !== ref || !ref.startsWith("refs/heads/")) return null;
    const newer = others;
    const descends = (c) => {
      const cmp = overBudget() ? budgetExhausted() : api([`repos/${repo}/compare/${sha}...${c}`]);
      return cmp.ok && cmp.data?.status === "ahead";
    };
    if (!newer.every(descends)) return null;
    // Retained analyses prove ancestry, not that the branch is still ahead (it
    // may have been reset). Only a branch head that descends from this commit
    // has a push of its own to gate and publish it.
    const head = overBudget() ? budgetExhausted() : api([`repos/${repo}/git/ref/${ref.slice("refs/".length)}`]);
    const headSha = head.ok ? head.data?.object?.sha : null;
    if (!headSha || headSha === sha || !descends(headSha)) return null;
    return {
      superseded: {
        status: "superseded",
        supersededBy: newer[0],
        message: `${ref} has moved on to ${newer[0].slice(0, 12)}, which descends from ${sha.slice(0, 12)}; the release run for that push gates and publishes it, so this run does not.`,
        alerts: [],
      },
    };
  };
  if (!after.ok) {
    // What the pages read before the error prove still counts.
    const seen = failedIn(after.data);
    if (seen.length) return fail(failedMessage(seen));
    // A partial page may miss analyses the wait already verified (an empty
    // page skips an out-of-order category; a short one can surface only an
    // older own analysis), so merge them back in before deciding.
    // Deduplicated by id; an analysis without one is kept (it only adds a
    // duplicate, which neither newest-selection nor coverage counts twice).
    const page = after.data ?? [];
    const pageIds = new Set(page.map((a) => a?.id).filter((id) => id !== undefined));
    const merged = [...page, ...collected.filter((a) => !a?.error && !(a?.id !== undefined && pageIds.has(a.id)))];
    const partial = analysisCoverage(merged, sha, ancestorShas);
    const { moved, behind } = movedPast(merged, sha, [...new Set([...coverage.present, ...partial.present])], ancestorShas);
    // Resolved over the recheck's own pages only: a category they did not
    // reach is unresolved, so it fails closed rather than supersede. Tried
    // even when no analysed category moved: after a timeout, a category that
    // never analysed the commit may have moved to a descendant.
    if (waitMinutes > 0) {
      const resolved = resolveMoved(after.data ?? []);
      if (resolved) return resolved.superseded;
    }
    if (moved && waitMinutes > 0) {
      return fail(`${movedText(moved)} Re-run the release from the latest commit, or use the override.`);
    }
    const stale = staleAlerts(after.data);
    if (stale) return stale;
    const ownResults = readBehind(behind);
    if (ownResults) return ownResults;
    // Only an outage fails open; a permission or validation error
    // (401/403/404/422) is a misconfiguration and fails closed.
    if (!isOutage(after)) return apiError(after, `re-reading analyses to confirm the alerts describe ${sha.slice(0, 12)} failed: ${after.message}`);
    // Keep the alerts already read: they still block. Only the freshness
    // check fails open.
    const note = `re-reading analyses to confirm the alerts describe ${sha.slice(0, 12)} failed (${after.message}), so freshness was not verified.`;
    return { status: "ok", message: message ? `${message} Also, ${note}` : note, alerts };
  }
  if (after.truncated) {
    return fail(`the latest ${MAX_ANALYSIS_PAGES * 100} code scanning analyses of ${ref} do not reach back far enough to recheck ${sha}, so its alerts cannot be trusted.`);
  }
  const late = analysisCoverage(after.data, sha, ancestorShas);
  if (late.failed.length) return fail(failedMessage(late.failed));
  // Categories that analysed the commit only after the wait count too: if one
  // has since moved on, its alerts describe another commit.
  const analysed = [...new Set([...coverage.present, ...late.present])];
  const past = analysed.length ? movedPast(after.data, sha, analysed, ancestorShas) : null;
  if (past?.unresolved.length) {
    return fail(`could not establish the latest analysis of ${ref} for ${past.unresolved.join(", ")}, so its alerts may describe another commit.`);
  }
  // Resolved over every expected category, whether or not one that analysed
  // the commit moved: after a timeout, a category that never analysed it may
  // be the one that moved to a descendant. A superseded run gates nothing, so
  // it need not read the commit's own results for the categories behind.
  const resolved = waitMinutes > 0 ? resolveMoved(after.data) : null;
  if (resolved) return resolved.superseded;
  if (past) {
    const { moved, behind } = past;
    // Out of order (#2684): an ancestor's analysis finished after the commit's,
    // so the ref's alerts for these categories describe the ancestor. Add the
    // commit's own results for them, read from its analysis.
    const own = readBehind(behind);
    if (own) return own;
    if (moved) {
      const text = movedText(moved);
      if (waitMinutes > 0) {
        return fail(`${text} Re-run the release from the latest commit, or use the override.`);
      } else {
        message = message ? `${message} ${text}` : text;
      }
    }
  }
  const stale = staleAlerts(after.data);
  if (stale) return stale;
  return { status: "ok", ...(message ? { message } : {}), alerts };
}

// --- CLI ------------------------------------------------------------------

function readResult(label, { file, json }) {
  try {
    if (file) return existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : undefined;
    return json ? JSON.parse(json) : undefined;
  } catch (err) {
    return { status: "error", message: `could not parse the ${label} result: ${err.message}`, alerts: [] };
  }
}

async function main(command) {
  const env = process.env;
  if (command === "code-scanning") {
    const requested = Number(env.WAIT_MINUTES ?? 0);
    if (!Number.isFinite(requested) || requested < 0) {
      writeFileSync(env.OUTPUT, JSON.stringify({ status: "error", message: `code-scanning-wait-minutes '${env.WAIT_MINUTES}' is not a non-negative number.`, alerts: [] }));
      return 0;
    }
    if (requested > MAX_WAIT_MINUTES) console.log(`::warning::code-scanning-wait-minutes ${requested} is capped at ${MAX_WAIT_MINUTES}.`);
    const result = await collectCodeScanning({
      repo: env.REPO,
      ref: normalizeRef(env.REF),
      sha: env.SHA,
      waitMinutes: Math.min(requested, MAX_WAIT_MINUTES),
      pollSeconds: Number(env.POLL_SECONDS ?? 30),
      // The caller's event and ref: a reusable workflow sees the caller's context.
      runEvent: env.GITHUB_EVENT_NAME,
      runRef: env.GITHUB_REF,
    });
    writeFileSync(env.OUTPUT, JSON.stringify(result));
    console.log(`Code scanning: ${result.status}${result.message ? ` - ${result.message}` : ""} (${result.alerts.length} open alerts)`);
    return 0;
  }

  if (command === "evaluate") {
    const results = {
      "code-scanning": readResult("code scanning", { file: env.CODE_SCANNING_FILE }),
      dependabot: readResult("Dependabot", { json: env.DEPENDABOT_RESULT }),
      "secret-scanning": readResult("secret scanning", { json: env.SECRET_SCANNING_RESULT }),
    };
    // The collect job failed outright (for example the runner died) rather
    // than recording an error, so its types have no trustworthy result.
    // `collect` has job-level continue-on-error, so its result can read as
    // success after a failure; COLLECT_COMPLETED is set only by its last step.
    const collectFailed = env.COLLECT_RESULT && env.COLLECT_RESULT !== "skipped"
      && (env.COLLECT_RESULT !== "success" || env.COLLECT_COMPLETED !== "true");
    if (collectFailed) {
      for (const type of ["dependabot", "secret-scanning"]) {
        results[type] ??= { status: "error", infra: true, message: `the collect job did not complete (result '${env.COLLECT_RESULT}').`, alerts: [] };
      }
    }
    const verdict = evaluate(
      {
        mode: env.MODE,
        threshold: env.THRESHOLD,
        alertTypes: env.ALERT_TYPES,
        onMissingCodeScanning: env.ON_MISSING_CODE_SCANNING,
        dependabotScopes: env.DEPENDABOT_SCOPES,
        overrideReason: env.OVERRIDE_REASON,
        overrideExpires: env.OVERRIDE_EXPIRES,
        ref: normalizeRef(env.REF),
        sha: env.SHA,
        today: new Date().toISOString().slice(0, 10),
      },
      results,
    );
    if (env.GITHUB_STEP_SUMMARY) appendFileSync(env.GITHUB_STEP_SUMMARY, `${verdict.summary}\n`);
    console.log(verdict.summary);
    const level = verdict.blocked ? "error" : "warning";
    for (const e of verdict.errors) console.log(`::${level}::${e}`);
    for (const a of verdict.blocking) console.log(`::${level}::${TYPE_LABELS[a.type]} alert #${a.number} (${a.severity ?? "secret"}): ${describeAlert(a.type, a)} ${a.url ?? ""}`);
    for (const u of verdict.unchecked) console.log(`::warning::Not checked (GitHub outage): ${u}`);
    for (const w of verdict.warnings) console.log(`::warning::${w}`);
    for (const n of verdict.notes) console.log(`::notice::${n}`);
    if (env.GITHUB_OUTPUT) appendFileSync(env.GITHUB_OUTPUT, `superseded=${verdict.superseded}\n`);
    console.log(`Security gate ${verdict.outcome}.`);
    return verdict.blocked ? 1 : 0;
  }

  console.error("usage: security-gate.mjs <code-scanning|evaluate>");
  return 2;
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  main(process.argv[2]).then(
    (code) => process.exit(code),
    (err) => {
      console.error(err);
      process.exit(1);
    },
  );
}
