// FORKED FROM camunda/sdk-infra — tests/security-gate.test.mjs
//   upstream: https://github.com/camunda/sdk-infra/blob/be7dff4a340a41241f960f028d469fa03b21c358/tests/security-gate.test.mjs
//   commit:   be7dff4a340a41241f960f028d469fa03b21c358
// Intentional changes from upstream:
//   1. Imports scripts/security-gate.mjs (this repo's layout).
//   2. Fail-open cases cover only GitHub outages; token and permission
//      failures are asserted to block (see the script's header and
//      docs/adr/0069-security-gate-fork.md). Adds isOutage tests.
//   3. Out-of-order analyses (#2684): movedPast, sarifAlerts and the
//      collectCodeScanning case where an ancestor's analysis finished last.
//   4. fakeApi keeps its `history` parameter third (compare and head follow),
//      and upstream's ancestor-fallback test is dropped (declined; see the
//      script's change 5): change 3's tests cover that case.
//   5. Fail-closed tables (#2837): every SARIF rule-reference form, and the
//      bounded ancestry check at HISTORY_DEPTH ± 1.
//
// Tests for scripts/security-gate.mjs, the decision logic behind
// .github/workflows/security-gate.yml. A bug here either lets a release
// through with open alerts or blocks every release, so the policy is
// exercised directly.
//
// Uses node:test (zero dependencies). Run with: node --test scripts/security-gate.test.mjs

import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  analysisCoverage,
  checkOverride,
  COLLECT_GRACE_MINUTES,
  HISTORY_DEPTH,
  collectCodeScanning,
  evaluate,
  isOutage,
  OUTAGE_PATTERN,
  movedPast,
  sarifAlerts,
  severityLevel,
} from "./security-gate.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const scriptPath = path.resolve(__dirname, "security-gate.mjs");

const SHA = "a".repeat(40);
const PREV = "b".repeat(40);
const NEXT = "c".repeat(40);
const OLDER = "d".repeat(40);
const T0 = Date.parse("2026-12-01T00:00:00Z");
// SHA's history, newest first, excluding SHA itself.
const HISTORY = [PREV, OLDER];

/** A code scanning analysis created `minutes` after T0. */
const analysis = (commit_sha, category, minutes, error = "") => ({
  commit_sha,
  category,
  tool: { name: "CodeQL" },
  created_at: new Date(T0 + minutes * 60_000).toISOString(),
  error,
});

const base = {
  mode: "enforce",
  threshold: "high",
  alertTypes: "code-scanning,dependabot,secret-scanning",
  onMissingCodeScanning: "fail",
  ref: "refs/heads/main",
  sha: SHA,
  today: "2026-12-01",
};
const ok = (alerts = []) => ({ status: "ok", alerts });
const clean = { "code-scanning": ok(), dependabot: ok(), "secret-scanning": ok() };

describe("checkOverride", () => {
  const today = "2026-12-01";

  it("is active with a reason and an expiry within 30 days", () => {
    const o = checkOverride({ reason: "hotfix for CVE-X", expires: "2026-12-31", today });
    assert.equal(o.active, true);
  });

  for (const [name, reason, expires, pattern] of [
    ["expired", "r", "2026-11-30", /expired on 2026-11-30/],
    ["too far ahead", "r", "2027-01-01", /more than 30 days/],
    ["missing reason", "", "2026-12-05", /needs a reason/],
    ["missing expiry", "r", "", /needs an expiry/],
    ["calendar-invalid date", "r", "2027-02-30", /not a valid/],
    ["out-of-range month", "r", "2026-13-01", /not a valid/],
  ]) {
    it(`is inactive when ${name}`, () => {
      const o = checkOverride({ reason, expires, today });
      assert.equal(o.active, false);
      assert.match(o.problem, pattern);
    });
  }
});

describe("analysisCoverage", () => {
  it("is incomplete until every category of the baseline commit has analysed sha", () => {
    const analyses = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 9)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.complete, false);
    assert.deepEqual(c.missing, ["CodeQL|actions"]);
  });

  it("requires a category an older ancestor had, even when the nearest analysed ancestor lacks it", () => {
    const analyses = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(OLDER, "rust", 5)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.complete, false);
    assert.deepEqual(c.missing, ["CodeQL|rust"]);
  });

  it("is complete once all categories have analysed sha", () => {
    const analyses = [analysis(SHA, "actions", 31), analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 9)];
    assert.equal(analysisCoverage(analyses, SHA, HISTORY).complete, true);
  });

  it("takes the baseline from sha's ancestors, not from a newer commit's partial run", () => {
    const analyses = [analysis(NEXT, "js", 40), analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 9)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.baselineSha, PREV);
    assert.equal(c.complete, false);
  });

  it("ignores a newer commit whose scan finished before sha's", () => {
    const analyses = [analysis(SHA, "js", 30), analysis(NEXT, "js", 25), analysis(PREV, "js", 10), analysis(PREV, "actions", 9)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.baselineSha, PREV);
    assert.deepEqual(c.missing, ["CodeQL|actions"]);
  });

  it("requires every category seen when no ancestor has been analysed", () => {
    const analyses = [analysis(SHA, "js", 30), analysis(NEXT, "actions", 25)];
    assert.deepEqual(analysisCoverage(analyses, SHA, HISTORY).missing, ["CodeQL|actions"]);
  });

  it("does not count a failed analysis as coverage", () => {
    const analyses = [analysis(SHA, "js", 30, "extraction failed"), analysis(PREV, "js", 10)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.complete, false);
    assert.deepEqual(c.failed, ["CodeQL|js: extraction failed"]);
  });

  it("blocks on a failed rerun even after an earlier success of the same category", () => {
    const analyses = [analysis(SHA, "js", 40, "extraction failed"), analysis(SHA, "js", 30), analysis(PREV, "js", 10)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.complete, false);
    assert.deepEqual(c.failed, ["CodeQL|js: extraction failed"]);
    assert.deepEqual(c.missing, ["CodeQL|js"]);
  });

  it("counts a successful rerun after a failure as coverage, in any input order", () => {
    const analyses = [analysis(SHA, "js", 30, "extraction failed"), analysis(PREV, "js", 10), analysis(SHA, "js", 40)];
    const c = analysisCoverage(analyses, SHA, HISTORY);
    assert.equal(c.complete, true);
    assert.deepEqual(c.failed, []);
  });

  it("is incomplete when sha has not been analysed at all", () => {
    assert.equal(analysisCoverage([analysis(PREV, "js", 10)], SHA, HISTORY).complete, false);
  });
});

describe("movedPast", () => {
  it("reports the commit whose analysis now determines the ref's alerts", () => {
    const analyses = [analysis(NEXT, "js", 40), analysis(SHA, "js", 30), analysis(SHA, "actions", 31)];
    assert.deepEqual(movedPast(analyses, SHA, ["CodeQL|js", "CodeQL|actions"]), { moved: NEXT, others: [NEXT], unresolved: [], behind: [] });
    assert.deepEqual(movedPast(analyses, SHA, ["CodeQL|actions", "CodeQL|go"]), { moved: null, others: [], unresolved: ["CodeQL|go"], behind: [] });
  });

  it("breaks created_at ties by id, whatever the input order", () => {
    const mine = { ...analysis(SHA, "js", 30), id: 100 };
    const next = { ...analysis(NEXT, "js", 30), id: 101 };
    for (const analyses of [[mine, next], [next, mine]]) {
      assert.deepEqual(movedPast(analyses, SHA, ["CodeQL|js"]), { moved: NEXT, others: [NEXT], unresolved: [], behind: [] });
    }
  });
});

describe("movedPast out of order (#2684)", () => {
  it("does not report an ancestor's later-finishing analysis as moved on, and names the commit's own analysis", () => {
    const own = { ...analysis(SHA, "rust", 20), id: 7 };
    const analyses = [analysis(PREV, "rust", 30), own];
    assert.deepEqual(movedPast(analyses, SHA, ["CodeQL|rust"], HISTORY), { moved: null, others: [], unresolved: [], behind: [{ key: "CodeQL|rust", own }] });
    // A non-ancestor still moves the ref on.
    assert.equal(movedPast([analysis(NEXT, "rust", 30), own], SHA, ["CodeQL|rust"], HISTORY).moved, NEXT);
  });
});

describe("sarifAlerts", () => {
  it("maps unsuppressed results to alerts with GitHub's severity levels", () => {
    const sarif = { runs: [{
      tool: { driver: { rules: [{ id: "r/hi", properties: { "security-severity": "7.5" } }] }, extensions: [{ rules: [{ id: "r/crit", properties: { "security-severity": "9.8" } }] }] },
      results: [
        { ruleId: "r/hi", locations: [{ physicalLocation: { artifactLocation: { uri: "a.rs" } } }] },
        { ruleId: "r/crit" },
        { ruleId: "r/hi", suppressions: [{ kind: "external" }] },
        { ruleId: "r/none" },
      ],
    }] };
    assert.deepEqual(sarifAlerts(sarif, "u", "analysis-7").map((a) => [a.rule, a.severity, a.path]), [["r/hi", "high", "a.rs"], ["r/crit", "critical", undefined], ["r/none", "critical", undefined]]); // unknown rule: fails closed (#2837)
    assert.deepEqual([severityLevel("3"), severityLevel("4"), severityLevel(""), severityLevel("x")], ["low", "medium", null, null]);
  });

  it("resolves index-only and component-scoped rule references", () => {
    const sarif = { runs: [{
      tool: {
        driver: { name: "CodeQL", rules: [{ id: "r/shared", properties: { "security-severity": "2" } }, { id: "r/idx", properties: { "security-severity": "8" } }] },
        extensions: [{ name: "pack", rules: [{ id: "r/shared", properties: { "security-severity": "9.5" } }] }],
      },
      results: [
        { ruleIndex: 1 },
        { rule: { index: 1 } },
        { ruleId: "r/shared", rule: { id: "r/shared", toolComponent: { index: 0 } } },
        { rule: { index: 0, toolComponent: { name: "pack" } } },
        { ruleId: "r/shared" },
        { rule: { index: 0, toolComponent: { name: "pack", index: -1 } } },
      ],
    }] };
    assert.deepEqual(sarifAlerts(sarif, "u").map((a) => [a.rule, a.severity]), [
      ["r/idx", "high"], ["r/idx", "high"], ["r/shared", "critical"], ["r/shared", "critical"], ["r/shared", "low"], ["r/shared", "critical"],
    ]);
  });

  // #2837: every rule-reference form resolves to the rule's own
  // security-severity, or fails closed (rated critical, so it blocks).
  // Never unrated: an unrated alert does not block.
  describe("rule-reference forms resolve or fail closed (#2837)", () => {
    const CRIT = { id: "r/crit", guid: "11111111-1111-1111-1111-111111111111", properties: { "security-severity": "9.8" } };
    const QUAL = { id: "r/quality", guid: "22222222-2222-2222-2222-222222222222", properties: {} };
    const LOW = { id: "r/low", guid: "33333333-3333-3333-3333-333333333333", properties: { "security-severity": "2" } };
    const EXT = { id: "r/ext", guid: "44444444-4444-4444-4444-444444444444", properties: { "security-severity": "7.5" } };
    const sarifOf = (result) => ({ runs: [{
      tool: { driver: { name: "CodeQL", rules: [QUAL, CRIT, LOW] }, extensions: [{ name: "pack", rules: [EXT] }] },
      results: [result],
    }] });
    const severityOf = (result) => sarifAlerts(sarifOf(result), "u")[0].severity;
    for (const [name, result, expected] of [
      // index
      ["ruleIndex", { ruleIndex: 1 }, "critical"],
      ["rule.index", { rule: { index: 1 } }, "critical"],
      ["ruleIndex of a rule without a severity", { ruleIndex: 0 }, null],
      ["ruleIndex -1 (the 'absent' sentinel) with an id", { ruleIndex: -1, ruleId: "r/crit" }, "critical"],
      // name (id)
      ["ruleId", { ruleId: "r/crit" }, "critical"],
      ["rule.id", { rule: { id: "r/crit" } }, "critical"],
      ["ruleId of a rule without a severity", { ruleId: "r/quality" }, null],
      ["unscoped ruleId only an extension has", { ruleId: "r/ext" }, "high"],
      // guid
      ["rule.guid", { rule: { guid: CRIT.guid } }, "critical"],
      ["rule.guid scoped to an extension", { rule: { guid: EXT.guid, toolComponent: { name: "pack" } } }, "high"],
      // both
      ["ruleIndex and ruleId agreeing", { ruleIndex: 1, ruleId: "r/crit" }, "critical"],
      ["ruleIndex, ruleId and guid agreeing", { ruleIndex: 1, ruleId: "r/crit", rule: { guid: CRIT.guid } }, "critical"],
      ["scoped index and id agreeing", { rule: { index: 0, id: "r/ext", toolComponent: { index: 0 } } }, "high"],
      ["ruleIndex of an unrated rule, ruleId of a critical one", { ruleIndex: 0, ruleId: "r/crit" }, "critical"],
      ["ruleIndex of an unrated rule, rule.index of a critical one", { ruleIndex: 0, rule: { index: 1 } }, "critical"],
      ["ruleId of an unrated rule, rule.id of a critical one", { ruleId: "r/quality", rule: { id: "r/crit" } }, "critical"],
      ["ruleIndex -1 with rule.index of a critical one", { ruleIndex: -1, rule: { index: 1 } }, "critical"],
      ["ruleIndex and rule.index agreeing", { ruleIndex: 0, rule: { index: 0 } }, null],
      ["ruleId and rule.id agreeing", { ruleId: "r/quality", rule: { id: "r/quality" } }, null],
      ["ruleIndex of a low rule, ruleId of a critical one", { ruleIndex: 2, ruleId: "r/crit" }, "critical"],
      ["ruleId and guid naming different rules", { ruleId: "r/low", rule: { guid: CRIT.guid } }, "critical"],
      // invalid
      ["no reference at all", {}, "critical"],
      ["ruleIndex out of range", { ruleIndex: 9 }, "critical"],
      ["ruleIndex out of range with a valid id", { ruleIndex: 9, ruleId: "r/low" }, "critical"],
      ["negative ruleIndex other than -1", { ruleIndex: -2 }, "critical"],
      ["non-integer ruleIndex", { ruleIndex: 1.5 }, "critical"],
      ["string ruleIndex", { ruleIndex: "1" }, "critical"],
      ["unknown ruleId", { ruleId: "r/unknown" }, "critical"],
      ["unknown guid", { rule: { guid: "99999999-9999-9999-9999-999999999999" } }, "critical"],
      ["unknown toolComponent", { rule: { index: 0, toolComponent: { name: "nope" } } }, "critical"],
      ["toolComponent index out of range", { rule: { index: 0, toolComponent: { index: 5 } } }, "critical"],
      ["driver rule id scoped to an extension", { rule: { id: "r/crit", toolComponent: { name: "pack" } } }, "critical"],
    ]) {
      it(`${name} → ${expected ?? "unrated"}`, () => assert.equal(severityOf(result), expected));
    }

    it("never rates a reference to a critical rule below critical, whatever the other references say", () => {
      // Exhaustive over every combination of index / id / guid, each one
      // absent, naming a driver rule, or invalid, with at least one naming CRIT.
      const indexes = [undefined, -1, 0, 1, 2, 9, -2];
      const ids = [undefined, "r/quality", "r/crit", "r/low", "r/unknown"];
      const guids = [undefined, QUAL.guid, CRIT.guid, LOW.guid, "nope"];
      for (const ruleIndex of indexes) for (const ruleId of ids) for (const guid of guids) {
        if (ruleIndex !== 1 && ruleId !== "r/crit" && guid !== CRIT.guid) continue;
        const result = { ...(ruleIndex === undefined ? {} : { ruleIndex }), ...(ruleId === undefined ? {} : { ruleId }), ...(guid === undefined ? {} : { rule: { guid } }) };
        assert.equal(severityOf(result), "critical", JSON.stringify(result));
      }
    });
  });
});

describe("evaluate", () => {
  it("passes when there are no alerts", () => {
    const v = evaluate(base, clean);
    assert.equal(v.blocked, false);
    assert.equal(v.outcome, "passed");
  });

  it("blocks on alerts at or above the threshold and lists them in the summary", () => {
    const v = evaluate(base, {
      ...clean,
      "code-scanning": ok([
        { number: 7, severity: "high", rule: "js/sql-injection", url: "https://x/7" },
        { number: 8, severity: "medium", rule: "js/weak" },
        { number: 9, severity: null, rule: "js/unused-variable" },
      ]),
      dependabot: ok([{ number: 3, severity: "critical", package: "lodash", ghsa: "GHSA-1" }]),
    });
    assert.equal(v.blocked, true);
    assert.deepEqual(v.blocking.map((x) => `${x.type}#${x.number}`), ["code-scanning#7", "dependabot#3"]);
    assert.match(v.summary, /\[#7\]\(https:\/\/x\/7\)/);
    assert.match(v.summary, /1 below threshold, 1 without a security severity/);
  });

  it("blocks on any open secret scanning alert", () => {
    const v = evaluate(base, { ...clean, "secret-scanning": ok([{ number: 1, secretType: "npm token" }]) });
    assert.equal(v.blocked, true);
  });

  it("respects a lower threshold", () => {
    const v = evaluate({ ...base, threshold: "medium" }, { ...clean, "code-scanning": ok([{ number: 8, severity: "medium" }]) });
    assert.equal(v.blocked, true);
  });

  it("blocks when a result never arrived or a check failed for a non-infrastructure reason", () => {
    assert.equal(evaluate(base, { "code-scanning": ok(), dependabot: ok() }).blocked, true);
    const v = evaluate(base, { ...clean, "code-scanning": { status: "error", message: "analysis failed", alerts: [] } });
    assert.equal(v.blocked, true);
    assert.match(v.errors[0], /Code scanning: analysis failed/);
  });

  it("blocks when the App token could not be minted: that is our configuration, not an outage", () => {
    const misconfigured = { status: "error", message: "could not mint a nanobpm-release App token", alerts: [] };
    const v = evaluate(base, { ...clean, dependabot: misconfigured, "secret-scanning": misconfigured });
    assert.equal(v.blocked, true);
    assert.equal(v.unchecked.length, 0);
    const reported = evaluate({ ...base, mode: "report" }, { ...clean, dependabot: misconfigured });
    assert.equal(reported.blocked, false);
    assert.equal(reported.outcome, "passed in report mode");
  });

  it("fails open on GitHub outages but still blocks on alerts it did read", () => {
    const down = { status: "error", infra: true, message: "listing Dependabot alerts failed: HTTP 503", alerts: [] };
    const v = evaluate(base, { ...clean, dependabot: down, "secret-scanning": down });
    assert.equal(v.blocked, false);
    assert.equal(v.outcome, "passed");
    assert.equal(v.unchecked.length, 2);
    assert.match(v.summary, /Not checked \(GitHub outage\)[\s\S]*HTTP 503/);
    const withAlert = evaluate(base, { ...clean, dependabot: down, "code-scanning": ok([{ number: 22, severity: "high" }]) });
    assert.equal(withAlert.blocked, true);
  });

  it("passes a skipped check with a warning", () => {
    const v = evaluate(base, { ...clean, dependabot: { status: "skipped", message: "not the default branch", alerts: [] } });
    assert.equal(v.blocked, false);
    assert.match(v.warnings.join(), /not the default branch/);
  });

  it("applies on-missing-code-scanning", () => {
    const results = { ...clean, "code-scanning": { status: "missing", message: "none", alerts: [] } };
    assert.equal(evaluate(base, results).blocked, true);
    const warned = evaluate({ ...base, onMissingCodeScanning: "warn" }, results);
    assert.equal(warned.blocked, false);
    assert.equal(warned.warnings.length, 1);
    assert.equal(evaluate({ ...base, onMissingCodeScanning: "pass" }, results).warnings.length, 0);
  });

  it("reports instead of blocking in report mode", () => {
    const v = evaluate({ ...base, mode: "report" }, { ...clean, dependabot: ok([{ number: 3, severity: "high" }]) });
    assert.equal(v.blocked, false);
    assert.equal(v.outcome, "passed in report mode");
  });

  it("passes under a valid override, and ignores an expired one", () => {
    const results = { ...clean, dependabot: ok([{ number: 3, severity: "high" }]) };
    const overridden = evaluate({ ...base, overrideReason: "hotfix", overrideExpires: "2026-12-10" }, results);
    assert.equal(overridden.blocked, false);
    assert.match(overridden.summary, /under override until 2026-12-10: hotfix/);
    const expired = evaluate({ ...base, overrideReason: "hotfix", overrideExpires: "2026-11-01" }, results);
    assert.equal(expired.blocked, true);
  });

  it("blocks only on runtime-scope Dependabot alerts by default, and lists the rest", () => {
    const dev = { number: 50, severity: "high", package: "tar", scope: "development" };
    const v = evaluate(base, { ...clean, dependabot: ok([dev]) });
    assert.equal(v.blocked, false);
    assert.match(v.summary, /1 in development scope \(not blocking\)/);
    assert.match(v.warnings.join("\n"), /development dependencies, so they do not block: #50 tar/);
    // A runtime alert, or one with no or an unknown scope, still blocks.
    for (const scope of ["runtime", undefined, null, "something-new"]) {
      assert.equal(evaluate(base, { ...clean, dependabot: ok([{ number: 51, severity: "high", scope }]) }).blocked, true, String(scope));
    }
  });

  it("blocks on development-scope alerts when dependabot-scopes includes development", () => {
    const dev = ok([{ number: 50, severity: "critical", package: "tar", scope: "development" }]);
    assert.equal(evaluate({ ...base, dependabotScopes: "runtime, development" }, { ...clean, dependabot: dev }).blocked, true);
  });

  it("fails closed on invalid dependabot-scopes", () => {
    assert.equal(evaluate({ ...base, dependabotScopes: "runtim" }, clean).blocked, true);
    assert.equal(evaluate({ ...base, dependabotScopes: " " }, clean).blocked, true);
  });

  it("passes a superseded run without counting code scanning, but other types still block", () => {
    const superseded = { status: "superseded", supersededBy: "c".repeat(40), message: "superseded", alerts: [] };
    const v = evaluate(base, { ...clean, "code-scanning": superseded });
    assert.equal(v.blocked, false);
    assert.equal(v.superseded, true);
    assert.equal(v.outcome, "superseded");
    assert.match(v.summary, /\| Code scanning \| superseded by c{12}/);
    const dep = ok([{ number: 9, severity: "critical", package: "x", scope: "runtime" }]);
    const both = evaluate(base, { ...clean, "code-scanning": superseded, dependabot: dep });
    assert.equal(both.blocked, true);
    assert.equal(both.superseded, true);
  });

  it("describes a code scanning alert with its rule, location, finding and first-seen date", () => {
    const alert = {
      number: 28, severity: "high", rule: "js/polynomial-redos", url: "https://x/28",
      description: "Polynomial regular expression used on uncontrolled data",
      path: "src/a.ts", line: 677, message: "May run slow on '/'.", firstSeen: "2026-12-12T20:02:33Z",
    };
    const v = evaluate(base, { ...clean, "code-scanning": ok([alert]) });
    assert.equal(v.blocked, true);
    assert.match(v.summary, /js\/polynomial-redos \(Polynomial regular expression used on uncontrolled data\) at src\/a\.ts:677\. May run slow on '\/'\. First seen 2026-12-12 20:02 UTC\./);
    // Older results without the extra fields still read as before.
    const bare = evaluate(base, { ...clean, "code-scanning": ok([{ number: 7, severity: "high", rule: "js/x", path: "src/b.ts" }]) });
    assert.match(bare.summary, /\| js\/x in src\/b\.ts \|/);
  });

  it("fails closed on invalid configuration", () => {
    assert.equal(evaluate({ ...base, mode: "reprot" }, clean).blocked, true);
    assert.equal(evaluate({ ...base, threshold: "severe" }, clean).blocked, true);
    assert.equal(evaluate({ ...base, alertTypes: "codescanning" }, clean).blocked, true);
  });
});

describe("collectCodeScanning", () => {
  const alertsPage = [[{ number: 4, rule: { id: "js/xss", security_severity_level: "high" }, html_url: "u" }]];
  const at = (minutes) => ({ committer: { date: new Date(T0 + minutes * 60_000).toISOString() } });
  // Committer dates (minutes after T0) for SHA and its history.
  const DATES = { [SHA]: 20, [PREV]: 0, [OLDER]: -200 };

  /**
   * `polls` is one list of analyses (newest first) per poll; a poll's list is
   * served 100 per page. The last entry is reused for the re-check made after
   * listing alerts.
   */
  function fakeApi(polls, dates = DATES, history = HISTORY, compare = { ok: true, data: { status: "ahead" } }, head = NEXT) {
    const calls = [];
    let poll = -1;
    const api = (args) => {
      const path = args.at(-1);
      calls.push(path);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...history].map((sha) => ({ sha, commit: at(dates[sha]) })) };
      if (path.includes("/compare/")) return typeof compare === "function" ? compare(path) : compare;
      if (path.includes("/git/ref/")) return { ok: true, data: { object: { sha: head } } };
      if (path.includes("/alerts")) return { ok: true, data: alertsPage };
      const page = Number(/[?&]page=(\d+)/.exec(path)?.[1] ?? 1);
      if (page === 1) poll = Math.min(poll + 1, polls.length - 1);
      const list = polls[poll];
      if (!Array.isArray(list)) return list;
      return { ok: true, data: list.slice((page - 1) * 100, page * 100) };
    };
    return { api, calls };
  }
  const opts = { repo: "camunda/x", ref: "refs/heads/main", sha: SHA, pollSeconds: 1, wait: async () => {} };
  const done = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(OLDER, "js", -100)];

  it("keeps the rule description, location, finding and first-seen date of each alert", async () => {
    const detailed = [[{
      number: 28,
      created_at: "2026-12-12T20:02:33Z",
      html_url: "u28",
      rule: { id: "js/polynomial-redos", security_severity_level: "high", description: "Polynomial regular expression used on uncontrolled data" },
      most_recent_instance: {
        location: { path: "src/a.ts", start_line: 677 },
        message: { text: "May run slow on '/'.\nMay run slow on '/'.\nMay run slow on '/'." },
      },
    }]];
    const { api } = fakeApi([done]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api: (args) => (args.at(-1).includes("/alerts") ? { ok: true, data: detailed } : api(args)) });
    assert.deepEqual(r.alerts, [{
      number: 28, severity: "high", rule: "js/polynomial-redos", url: "u28",
      description: "Polynomial regular expression used on uncontrolled data",
      path: "src/a.ts", line: 677, message: "May run slow on '/'.", firstSeen: "2026-12-12T20:02:33Z",
    }]);
  });

  it("waits for the commit's analysis, then lists the ref's open alerts", async () => {
    const { api, calls } = fakeApi([[analysis(PREV, "js", 10), analysis(OLDER, "js", -100)], done]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "ok", r.message);
    assert.deepEqual(r.alerts, [{ number: 4, severity: "high", rule: "js/xss", url: "u" }]);
    // Two polls, then the recheck after listing alerts.
    assert.equal(calls.filter((c) => c.includes("&page=1")).length, 3);
  });

  it("fails closed when a new analysis of the commit lands while alerts are read", async () => {
    // The rerun at minute 40 completes after the wait saw minute 30's analysis.
    const { api } = fakeApi([done, [analysis(SHA, "js", 40), ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /new analysis of a{12}.*js/);
  });

  it("fails closed when a new category analyses the commit while alerts are read, even with waiting disabled", async () => {
    const { api } = fakeApi([done, [analysis(SHA, "rust", 40), ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /new analysis.*rust/);
  });

  it("pages back until it finds an older analysis of the commit", async () => {
    const filler = Array.from({ length: 150 }, (_, i) => analysis(NEXT, "js", 200 - i));
    const { api, calls } = fakeApi([[...filler, ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.ok(calls.some((c) => c.includes("&page=2")));
    // The ref has since moved on to NEXT, which only warns with waiting disabled.
    assert.equal(r.status, "ok");
    assert.match(r.message, /moved on to c{12}/);
  });

  it("pages back past the baseline's commit date to see all of its categories", async () => {
    // A rerun of the baseline's js scan is far newer than its actions scan,
    // which only appears on page 2.
    const filler = Array.from({ length: 98 }, (_, i) => analysis("e".repeat(40), "js", 189 - 2 * i));
    const page1 = [analysis(SHA, "js", 200), analysis(PREV, "js", 190), ...filler];
    const page2 = [analysis(PREV, "actions", -100), analysis(PREV, "js", -110)];
    const { api, calls } = fakeApi([[...page1, ...page2]], { ...DATES, [SHA]: 100, [PREV]: -300 });
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.ok(calls.some((c) => c.includes("&page=2")));
    assert.match(r.message, /has not been analysed by CodeQL\|actions/);
  });

  it("pages back across the whole history to find a category only an older ancestor had", async () => {
    // PREV (the nearest analysed ancestor) has only js; OLDER's rust scan is on page 2.
    const filler = Array.from({ length: 98 }, (_, i) => analysis("e".repeat(40), "js", 189 - 2 * i));
    const page1 = [analysis(SHA, "js", 200), analysis(PREV, "js", 190), ...filler];
    const page2 = [analysis(OLDER, "rust", -250), analysis(OLDER, "js", -260)];
    const { api, calls } = fakeApi([[...page1, ...page2]], { ...DATES, [SHA]: 150, [PREV]: 90, [OLDER]: -300 });
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.ok(calls.some((c) => c.includes("&page=2")));
    assert.match(r.message, /has not been analysed by CodeQL\|rust/);
  });

  it("bounds the history so 100 ancestors with many categories stay inside the page cap", async () => {
    const shas = Array.from({ length: 100 }, (_, i) => i.toString(16).padStart(40, "0"));
    const cats = Array.from({ length: 12 }, (_, i) => `cat${i}`);
    const dates = { [SHA]: 1000 };
    const list = [];
    for (const c of cats) list.push(analysis(SHA, c, 1010));
    shas.forEach((s, i) => {
      dates[s] = 900 - i * 120;
      for (const c of cats) list.push(analysis(s, c, dates[s] + 5));
    });
    assert.ok(list.length > 1000);
    const { api, calls } = fakeApi([list], dates, shas);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.equal(r.status, "ok", r.message);
    assert.ok(!calls.some((c) => c.includes("&page=5")));
    assert.ok(calls.some((c) => c.includes(`per_page=${HISTORY_DEPTH + 1}`)));
  });

  it("fails closed when the page cap stops it proving which categories are required", async () => {
    const flood = Array.from({ length: 1000 }, (_, i) => analysis(NEXT, "js", 5000 - i));
    const { api } = fakeApi([[analysis(SHA, "js", 6000), ...flood]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /do not reach back far enough/);
  });

  it("reads the commit's own analysis when an ancestor's analysis finished last (#2684)", async () => {
    const own = { ...analysis(SHA, "js", 30), id: 42 };
    const list = [analysis(PREV, "js", 35), own, analysis(OLDER, "js", -100)];
    const { api: base, calls } = fakeApi([list]);
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [{ ruleId: "js/new" }] }] };
    const api = (args) => (args.at(-1).endsWith("/analyses/42") ? { ok: true, data: sarif } : base(args));
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "ok", r.message);
    assert.doesNotMatch(r.message, /moved on/);
    assert.match(r.message, /out of order.*analysis 42/);
    assert.ok(calls.length);
    // The ref's alerts plus the commit's own findings.
    assert.deepEqual(r.alerts.map((a) => [a.rule, a.severity]), [["js/xss", "high"], ["js/new", "high"]]);
  });

  // #2837: the ancestry check sees only HISTORY_DEPTH ancestors. An ancestor
  // just inside the bound is recognised as out of order (#2684); one just
  // past it is indistinguishable from an unrelated commit and must fail
  // closed, never pass on alerts that describe another commit.
  describe("bounded ancestry at HISTORY_DEPTH ± 1 (#2837)", () => {
    const deep = Array.from({ length: HISTORY_DEPTH + 2 }, (_, i) => (i + 1).toString(16).padStart(40, "f"));
    const dates = { [SHA]: 1000 };
    deep.forEach((s, i) => { dates[s] = 900 - i * 10; });
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [{ ruleId: "js/new" }] }] };
    // The commit at `depth` (1 = parent) analysed js last, after SHA's own analysis 42.
    const run = (depth, runEvent) => {
      const list = [analysis(deep[depth - 1], "js", 1100), { ...analysis(SHA, "js", 1050), id: 42 }, ...deep.map((s) => analysis(s, "js", dates[s] + 1))];
      // Real compare: SHA...ancestor is "behind", never "ahead".
      const compare = (p) => ({ ok: true, data: { status: deep.some((s) => p.endsWith(`...${s}`)) ? "behind" : "ahead" } });
      const { api: base } = fakeApi([list], dates, deep, compare, deep[depth - 1]);
      const api = (args) => (args.at(-1).endsWith("/analyses/42") ? { ok: true, data: sarif } : base(args));
      return collectCodeScanning({ ...opts, waitMinutes: 5, runEvent, runRef: opts.ref, api });
    };

    for (const runEvent of ["push", "workflow_dispatch"]) {
      for (const depth of [HISTORY_DEPTH - 1, HISTORY_DEPTH]) {
        it(`reads the commit's own findings for an ancestor at depth ${depth} (${runEvent})`, async () => {
          const r = await run(depth, runEvent);
          assert.equal(r.status, "ok", r.message);
          assert.match(r.message, /out of order.*analysis 42/);
          assert.ok(r.alerts.some((a) => a.rule === "js/new" && a.severity === "high"));
        });
      }
      it(`fails closed for an ancestor at depth ${HISTORY_DEPTH + 1}, past the bound (${runEvent})`, async () => {
        const r = await run(HISTORY_DEPTH + 1, runEvent);
        assert.equal(r.status, "error", r.message);
        assert.match(r.message, /moved on/);
      });
    }

    it("movedPast classifies the bound exactly: inside is behind, past is moved", () => {
      const ancestors = deep.slice(0, HISTORY_DEPTH);
      for (const depth of [1, HISTORY_DEPTH - 1, HISTORY_DEPTH, HISTORY_DEPTH + 1, HISTORY_DEPTH + 2]) {
        const list = [analysis(deep[depth - 1], "js", 1100), analysis(SHA, "js", 1050)];
        const p = movedPast(list, SHA, ["CodeQL|js"], ancestors);
        if (depth <= HISTORY_DEPTH) assert.deepEqual([p.moved, p.behind.length], [null, 1], `depth ${depth}`);
        else assert.deepEqual([p.moved, p.behind.length], [deep[depth - 1], 0], `depth ${depth}`);
      }
    });
  });

  describe("dismissed alerts in the out-of-order fallback (#4146)", () => {
    const list = [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 30), id: 42 }, analysis(OLDER, "js", -100)];
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [
      { ruleId: "js/new", properties: { "github/alertNumber": 7 }, locations: [{ physicalLocation: { artifactLocation: { uri: "a.rs" } } }] },
      { ruleId: "js/new", properties: { "github/alertNumber": 8 }, locations: [{ physicalLocation: { artifactLocation: { uri: "a.rs" } } }] },
    ] }] };
    const withAlerts = (alertRes) => {
      const { api: base } = fakeApi([list]);
      return (args) => {
        const path = args.at(-1);
        if (path.endsWith("/analyses/42")) return { ok: true, data: sarif };
        const m = path.match(/code-scanning\/alerts\/(\d+)$/);
        return m ? alertRes(Number(m[1])) : base(args);
      };
    };

    it("drops a result whose alert is dismissed and keeps a new finding in the same file and rule", async () => {
      const api = withAlerts((n) => ({ ok: true, data: { number: n, state: n === 7 ? "dismissed" : "open" } }));
      const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
      assert.equal(r.status, "ok", r.message);
      // Alert 7 (dismissed) is dropped; alert 8, same rule and file, blocks.
      assert.deepEqual(r.alerts.filter((a) => a.rule === "js/new").map((a) => a.path), ["a.rs"]);
      assert.ok(r.alerts.every((a) => !("alertNumber" in a)));
    });

    it("fails closed when a dismissal cannot be read", async () => {
      const api = withAlerts(() => ({ ok: false, status: 403, message: "HTTP 403" }));
      const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
      assert.equal(r.status, "error");
      assert.match(r.message, /alert 7/);
    });

    for (const res of [{ ok: false, status: 503, message: "HTTP 503" }, { ok: false, status: 429, message: "HTTP 429" }, { ok: false, status: null, message: "timed out" }]) {
      it(`fails closed, not as an outage, when a dismissal read hits ${res.message}`, async () => {
        const api = withAlerts(() => res);
        const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
        assert.equal(r.status, "error");
        assert.equal(r.infra, undefined);
        assert.match(r.message, /alert 7/);
      });
    }

    it("keeps a result that carries no alert number", async () => {
      const bare = { runs: [{ ...sarif.runs[0], results: [{ ruleId: "js/new" }] }] };
      const { api: base } = fakeApi([list]);
      const api = (args) => (args.at(-1).endsWith("/analyses/42") ? { ok: true, data: bare } : base(args));
      const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
      assert.equal(r.status, "ok", r.message);
      assert.equal(r.alerts.filter((a) => a.rule === "js/new").length, 1);
    });
  });

  it("fails closed when the commit's own out-of-order analysis cannot be read", async () => {
    const list = [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 30), id: 42 }, analysis(OLDER, "js", -100)];
    const { api: base } = fakeApi([list]);
    const api = (args) => (args.at(-1).endsWith("/analyses/42") ? { ok: false, status: 403, message: "HTTP 403" } : base(args));
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.equal(r.infra, undefined);
  });

  it("fails closed when the ref moved past the commit before alerts were read", async () => {
    const { api } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /moved on to c{12}/);
  });

  it("fails closed when the recheck cannot find a checked category's latest analysis", async () => {
    const { api } = fakeApi([done, [analysis(NEXT, "other", 40)]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /could not establish the latest analysis/);
  });

  it("errors at once when the commit's analysis failed", async () => {
    const { api } = fakeApi([[analysis(SHA, "js", 30, "out of memory"), analysis(PREV, "js", 10)]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /out of memory/);
  });

  it("falls back to the ref's latest analysis when the commit's does not arrive in time", async () => {
    let t = 0;
    const { api } = fakeApi([[analysis(PREV, "js", 10), analysis(OLDER, "js", -100)]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    // The ref's open alerts are still read and can block.
    assert.equal(r.status, "ok");
    assert.equal(r.alerts.length, 1);
    assert.match(r.message, /did not finish analysing[\s\S]*not checked/);
  });

  it("errors when a failed rerun follows an earlier successful analysis of the commit", async () => {
    const { api } = fakeApi([[analysis(SHA, "js", 40, "extraction failed"), ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /extraction failed/);
  });

  it("stops starting requests once the wait plus grace budget is spent, as an outage", async () => {
    // Slow requests (20 minutes each, each within its own timeout) carry the
    // last poll past the wait and the grace: no further request may start.
    let t = 0;
    const { api: inner, calls } = fakeApi([[analysis(PREV, "js", 10), analysis(OLDER, "js", -100)]]);
    const api = (args) => { t += 20 * 60_000; return inner(args); };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 45, api, now: () => t });
    assert.ok(t <= (45 + COLLECT_GRACE_MINUTES + 20) * 60_000, `collection ran for ${t / 60_000} minutes`);
    assert.equal(r.status, "error");
    assert.equal(r.infra, true);
    assert.match(r.message, /budget/);
    assert.ok(!calls.some((c) => c.includes("/alerts")));
  });

  it("on a timeout, still fails closed when a category the commit did analyse has moved on", async () => {
    let t = 0;
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const { api } = fakeApi([partial, [analysis(NEXT, "js", 40), ...partial]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "error");
    assert.notEqual(r.infra, true);
    assert.match(r.message, /moved on to c{12}/);
  });

  it("on a timeout, fails closed when the missing category reports a failed analysis during the recheck", async () => {
    let t = 0;
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const { api } = fakeApi([partial, [analysis(SHA, "actions", 35, "extraction failed"), ...partial]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "error");
    assert.notEqual(r.infra, true);
    assert.match(r.message, /extraction failed/);
  });

  it("on a timeout with nothing analysed yet, still blocks on a late analysis failure", async () => {
    let t = 0;
    const before = [analysis(PREV, "js", 10), analysis(OLDER, "js", -100)];
    const { api } = fakeApi([before, [analysis(SHA, "js", 35, "extraction failed"), ...before]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "error");
    assert.match(r.message, /extraction failed/);
  });

  it("rechecks a window that reaches every analysis of the commit, not just the first page", async () => {
    let t = 0;
    // js analysed the commit; actions timed out, then failed. The failure sits
    // on page 2, behind 100 newer analyses of other commits.
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const filler = Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 300 - i));
    const recheck = [analysis(SHA, "js", 301), ...filler, analysis(SHA, "actions", 31, "extraction failed"), ...partial];
    const { api, calls } = fakeApi([partial, recheck]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.ok(calls.some((c) => c.includes("&page=2")));
    assert.equal(r.status, "error");
    assert.match(r.message, /extraction failed/);
  });

  it("blocks on a failed analysis seen on a page read before an API error", async () => {
    // Page 1 shows the commit's failed analysis; page 2 errors.
    const page1 = [analysis(SHA, "js", 30, "extraction failed"), ...Array.from({ length: 99 }, (_, i) => analysis(NEXT, "other", 200 - i))];
    const calls = [];
    const api = (args) => {
      const path = args.at(-1);
      calls.push(path);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.notEqual(r.infra, true);
    assert.match(r.message, /extraction failed/);
  });

  it("on a timeout, fails closed when a category that finished late has moved on", async () => {
    let t = 0;
    // js analysed the commit in time; actions finished during alert listing
    // and was then superseded by a newer commit.
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const recheck = [analysis(NEXT, "actions", 40), analysis(SHA, "actions", 35), ...partial];
    const { api } = fakeApi([partial, recheck]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "error");
    assert.match(r.message, /moved on to c{12}/);
  });

  it("blocks on a moved ref seen on a recheck page read before an API error", async () => {
    let poll = 0;
    const page1 = [analysis(NEXT, "js", 40), ...Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 39 - i * 0.1))];
    const api = (args) => {
      const path = args.at(-1);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: alertsPage };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: done };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /moved on to c{12}/);
  });

  it("fails closed on a new analysis of the commit seen on a recheck page read before an outage", async () => {
    let poll = 0;
    // The recheck's first page holds an analysis of the commit that completed
    // after the alerts were listed; the next page then fails with a 502.
    const page1 = [analysis(SHA, "js", 45), ...Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 44 - i * 0.1))];
    const api = (args) => {
      const path = args.at(-1);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: [[]] };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: done };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /new analysis of/);
  });

  // The outage branch must not fail open on an out-of-order category: the
  // partial recheck page shows PREV's analysis newer than SHA's, so the ref's
  // alerts describe PREV and SHA's own results must still be read.
  const outOfOrderOutage = (sarifResponse) => {
    let poll = 0;
    const page1 = [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 30), id: 42 }, ...Array.from({ length: 98 }, (_, i) => analysis("e".repeat(40), "other", 29 - i * 0.1))];
    return (args) => {
      const path = args.at(-1);
      if (path.endsWith("/analyses/42")) return sarifResponse;
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: [[]] };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: [{ ...analysis(SHA, "js", 30), id: 42 }, analysis(PREV, "js", 20), analysis(OLDER, "js", -100)] };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
  };

  it("reads the commit's own analysis when the recheck hits an outage after showing an out-of-order category (#2684)", async () => {
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [{ ruleId: "js/new" }] }] };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api: outOfOrderOutage({ ok: true, data: sarif }) });
    assert.equal(r.status, "ok", r.message);
    assert.match(r.message, /out of order.*analysis 42/);
    assert.deepEqual(r.alerts.map((a) => [a.rule, a.severity]), [["js/new", "high"]]);
  });

  it("keeps known alerts and checks when reading the out-of-order analysis hits an outage", async () => {
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api: outOfOrderOutage({ ok: false, status: 502, message: "bad gateway" }) });
    assert.equal(r.status, "ok", r.message);
    assert.equal(r.infra, undefined);
    assert.match(r.message, /reading analysis 42.*not checked/);
    assert.match(r.message, /freshness was not verified/);
  });

  it("keeps the ref's alerts when reading an out-of-order analysis hits an outage on a complete recheck", async () => {
    const list = [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 30), id: 42 }, analysis(OLDER, "js", -100)];
    const { api: inner } = fakeApi([list]);
    const api = (args) => (args.at(-1).endsWith("/analyses/42") ? { ok: false, status: 502, message: "bad gateway" } : inner(args));
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "ok", r.message);
    assert.deepEqual(r.alerts.map((a) => a.rule), ["js/xss"]);
    assert.ok(evaluate(base, { ...clean, "code-scanning": r }).blocked);
  });

  it("finds the commit's own analysis from the wait when the recheck outage hides it (#2684)", async () => {
    let poll = 0;
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [{ ruleId: "js/new" }] }] };
    const page1 = [analysis(PREV, "js", 35), ...Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 34 - i * 0.1))];
    const api = (args) => {
      const path = args.at(-1);
      if (path.endsWith("/analyses/42")) return { ok: true, data: sarif };
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: [[]] };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: [{ ...analysis(SHA, "js", 30), id: 42 }, analysis(PREV, "js", 20), analysis(OLDER, "js", -100)] };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "ok", r.message);
    assert.match(r.message, /out of order.*analysis 42/);
    assert.deepEqual(r.alerts.map((a) => [a.rule, a.severity]), [["js/new", "high"]]);
  });

  // A recheck outage must not discard analyses the wait already verified.
  const waitedOutOfOrder = (recheckPage1) => {
    let poll = 0;
    const sarif = { runs: [{ tool: { driver: { rules: [{ id: "js/new", properties: { "security-severity": "8" } }] } }, results: [{ ruleId: "js/new" }] }] };
    return (args) => {
      const path = args.at(-1);
      if (path.endsWith("/analyses/42")) return { ok: true, data: sarif };
      if (path.endsWith("/analyses/41")) return { ok: true, data: { runs: [] } };
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: [[]] };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 30), id: 42 }, { ...analysis(SHA, "js", 25), id: 41 }, analysis(OLDER, "js", -100)] };
      if (recheckPage1 && /[?&]page=1(&|$)/.test(path)) return { ok: true, data: recheckPage1 };
      return { ok: false, status: 502, message: "bad gateway" };
    };
  };

  it("keeps the wait's out-of-order category when the recheck outage returns no page", async () => {
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api: waitedOutOfOrder(null) });
    assert.equal(r.status, "ok", r.message);
    assert.match(r.message, /out of order.*analysis 42/);
    assert.deepEqual(r.alerts.map((a) => [a.rule, a.severity]), [["js/new", "high"]]);
  });

  it("reads the newest own analysis when a partial recheck page shows only an older one", async () => {
    const page1 = [analysis(PREV, "js", 35), { ...analysis(SHA, "js", 25), id: 41 }, ...Array.from({ length: 98 }, (_, i) => analysis("e".repeat(40), "other", 24 - i * 0.1))];
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api: waitedOutOfOrder(page1) });
    assert.equal(r.status, "ok", r.message);
    assert.match(r.message, /analysis 42/);
    assert.deepEqual(r.alerts.map((a) => [a.rule, a.severity]), [["js/new", "high"]]);
  });

  it("fails closed when the recheck hits an outage and the out-of-order analysis cannot be read", async () => {
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api: outOfOrderOutage({ ok: false, status: 403, message: "HTTP 403" }) });
    assert.equal(r.status, "error");
    assert.match(r.message, /reading analysis 42/);
  });

  it("fails closed when an ancestor's first analysis in a new category lands during the recheck", async () => {
    // The wait saw only JavaScript; Rust analysed PREV after the alerts were listed.
    const { api } = fakeApi([done, [analysis(PREV, "rust", 35), ...done]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /started analysing .*rust/);
  });

  it("fails closed when a new required category appears on a recheck page read before an outage", async () => {
    let poll = 0;
    const page1 = [analysis(PREV, "rust", 45), ...Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 44 - i * 0.1))];
    const api = (args) => {
      const path = args.at(-1);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: [[]] };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: done };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /started analysing .*rust/);
  });

  for (const status of [401, 403, 404, 422]) {
    it(`fails closed when the freshness recheck returns ${status}`, async () => {
      const { api } = fakeApi([done, { ok: false, status, message: "forbidden" }]);
      const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
      assert.equal(r.status, "error");
      assert.notEqual(r.infra, true);
    });
  }

  const pushRun = { runEvent: "push", runRef: "refs/heads/main" };

  it("reports superseded when a push run's branch moved on to a descendant", async () => {
    const { api, calls } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]]);
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api });
    assert.equal(r.status, "superseded", r.message);
    assert.equal(r.supersededBy, NEXT);
    assert.deepEqual(r.alerts, []);
    assert.ok(calls.some((c) => c.includes(`/compare/${SHA}...${NEXT}`)));
  });

  it("still fails closed on a moved ref outside a push to that branch", async () => {
    for (const run of [{ runEvent: "workflow_dispatch", runRef: "refs/heads/main" }, { runEvent: "push", runRef: "refs/tags/v1.2.3" }, {}]) {
      const { api } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]]);
      const r = await collectCodeScanning({ ...opts, ...run, waitMinutes: 5, api });
      assert.equal(r.status, "error", JSON.stringify(run));
      assert.match(r.message, /moved on to c{12}/);
    }
  });

  it("still fails closed when the newer commit is not a descendant, or the compare fails", async () => {
    for (const compare of [{ ok: true, data: { status: "diverged" } }, { ok: false, status: 502, message: "bad gateway" }]) {
      const { api } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]], DATES, HISTORY, compare);
      const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api });
      assert.equal(r.status, "error");
      assert.match(r.message, /moved on to c{12}/);
    }
  });

  it("still fails closed when the branch head no longer descends from the commit", async () => {
    // The branch was reset back to SHA after NEXT was analysed: NEXT's analysis
    // lingers, but no newer push exists to publish anything.
    const { api } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]], DATES, HISTORY, undefined, SHA);
    const reset = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api });
    assert.equal(reset.status, "error");
    assert.match(reset.message, /moved on to c{12}/);
    // Or it was reset to a commit that does not descend from SHA.
    const other = "f".repeat(40);
    const cmp = (path) => ({ ok: true, data: { status: path.endsWith(`...${other}`) ? "diverged" : "ahead" } });
    const { api: api2 } = fakeApi([done, [analysis(NEXT, "js", 40), ...done]], DATES, HISTORY, cmp, other);
    assert.equal((await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api: api2 })).status, "error");
  });

  it("does not supersede from a partial recheck that left a category unresolved", async () => {
    // SHA was analysed by js and actions. The recheck's first page shows a
    // descendant for js only, then the API fails before actions is found.
    const both = [analysis(SHA, "js", 30), analysis(SHA, "actions", 31), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const page1 = [analysis(NEXT, "js", 40), ...Array.from({ length: 99 }, (_, i) => analysis("e".repeat(40), "other", 39 - i * 0.1))];
    let poll = 0;
    const api = (args) => {
      const path = args.at(-1);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: alertsPage };
      if (path.includes("/compare/")) return { ok: true, data: { status: "ahead" } };
      if (path.includes("/git/ref/")) return { ok: true, data: { object: { sha: NEXT } } };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: both };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.match(r.message, /moved on to c{12}/);
  });

  it("after a timeout, checks the categories that never analysed the commit before superseding", async () => {
    let t = 0;
    // js analysed SHA then moved to a descendant; actions never analysed SHA
    // and its newest analysis is of diverged history.
    const other = "f".repeat(40);
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const recheck = [analysis(NEXT, "js", 40), analysis(other, "actions", 39), ...partial];
    const cmp = (path) => ({ ok: true, data: { status: path.endsWith(`...${other}`) ? "diverged" : "ahead" } });
    const { api } = fakeApi([partial, recheck], DATES, HISTORY, cmp);
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "error");
    assert.match(r.message, /moved on/);
    // With actions still on the ancestor, the same run is superseded.
    t = 0;
    const { api: api2 } = fakeApi([partial, [analysis(NEXT, "js", 40), ...partial]]);
    assert.equal((await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 1, api: api2, now: () => (t += 60_000) })).status, "superseded");
  });

  it("after a timeout, supersedes when only a category that never analysed the commit moved to a descendant", async () => {
    let t = 0;
    // js analysed SHA and is still on it; actions never analysed SHA and its
    // newest analysis is of a descendant the branch has moved on to.
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const { api } = fakeApi([partial, [analysis(NEXT, "actions", 40), ...partial]]);
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "superseded", r.message);
    assert.equal(r.supersededBy, NEXT);
    // Not on a push run: no supersession, the ordinary timeout result.
    t = 0;
    const { api: api2 } = fakeApi([partial, [analysis(NEXT, "actions", 40), ...partial]]);
    assert.notEqual((await collectCodeScanning({ ...opts, waitMinutes: 1, api: api2, now: () => (t += 60_000) })).status, "superseded");
  });

  it("after a timeout with no category analysing the commit, supersedes when the branch moved to a descendant", async () => {
    let t = 0;
    const partial = [analysis(PREV, "js", 10)];
    const { api } = fakeApi([partial, [analysis(NEXT, "js", 40), ...partial]]);
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "superseded", r.message);
  });

  it("after a timeout, supersedes from a partial recheck when only a never-analysed category moved", async () => {
    let t = 0;
    const partial = [analysis(SHA, "js", 30), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const page1 = [analysis(NEXT, "actions", 45), analysis(SHA, "js", 30), ...Array.from({ length: 98 }, (_, i) => analysis("e".repeat(40), "js", 9 - i * 0.01))];
    let poll = 0;
    const api = (args) => {
      const path = args.at(-1);
      if (path.includes("/commits?")) return { ok: true, data: [SHA, ...HISTORY].map((sha) => ({ sha, commit: at(DATES[sha]) })) };
      if (path.includes("/alerts")) return { ok: true, data: alertsPage };
      if (path.includes("/compare/")) return { ok: true, data: { status: "ahead" } };
      if (path.includes("/git/ref/")) return { ok: true, data: { object: { sha: NEXT } } };
      if (/[?&]page=1(&|$)/.test(path)) poll += 1;
      if (poll === 1) return { ok: true, data: partial };
      if (/[?&]page=2/.test(path)) return { ok: false, status: 502, message: "bad gateway" };
      return { ok: true, data: page1 };
    };
    const r = await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 1, api, now: () => (t += 60_000) });
    assert.equal(r.status, "superseded", r.message);
  });

  it("treats a mix of an ancestor and a descendant as moved on", async () => {
    const both = [analysis(SHA, "js", 30), analysis(SHA, "actions", 31), analysis(PREV, "js", 10), analysis(PREV, "actions", 11)];
    const recheck = [analysis(NEXT, "actions", 41), analysis(PREV, "js", 40), ...both];
    const { api } = fakeApi([both, recheck]);
    assert.equal((await collectCodeScanning({ ...opts, ...pushRun, waitMinutes: 5, api })).status, "superseded");
    const { api: api2 } = fakeApi([both, recheck]);
    assert.equal((await collectCodeScanning({ ...opts, waitMinutes: 5, api: api2 })).status, "error");
  });

  it("keeps the alerts it read when the freshness recheck fails", async () => {
    const { api } = fakeApi([done, { ok: false, status: 502, message: "bad gateway" }]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "ok");
    assert.equal(r.alerts.length, 1);
    assert.match(r.message, /freshness was not verified/);
    const v = evaluate(base, { ...clean, "code-scanning": r });
    assert.equal(v.blocked, true);
  });

  it("reads the latest analysis with a warning when waiting is disabled", async () => {
    const { api } = fakeApi([[analysis(PREV, "js", 10), analysis(OLDER, "js", -100)]]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 0, api });
    assert.equal(r.status, "ok");
    assert.match(r.message, /waiting is disabled/);
  });

  it("reports missing when code scanning is not enabled, with a hint for tag refs", async () => {
    const { api } = fakeApi([{ ok: false, status: 403, message: "Code scanning is not enabled for this repository" }]);
    const r = await collectCodeScanning({ ...opts, ref: "refs/tags/v1.2.3", waitMinutes: 5, api });
    assert.equal(r.status, "missing");
    assert.match(r.message, /set the gate's `ref` input/);
  });

  it("reports 5xx API failures as a GitHub outage", async () => {
    const { api } = fakeApi([{ ok: false, status: 500, message: "boom" }]);
    const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
    assert.equal(r.status, "error");
    assert.equal(r.infra, true);
  });

  it("fails closed on auth and permission API failures (our configuration)", async () => {
    for (const status of [401, 403]) {
      const { api } = fakeApi([{ ok: false, status, message: "Resource not accessible by integration" }]);
      const r = await collectCodeScanning({ ...opts, waitMinutes: 5, api });
      assert.equal(r.status, "error", String(status));
      assert.notEqual(r.infra, true, String(status));
    }
  });
});

describe("isOutage", () => {
  it("counts 5xx, 429 and network failures as outages", () => {
    for (const status of [500, 502, 503, 504, 429]) assert.equal(isOutage({ status, message: "" }), true, String(status));
    assert.equal(isOutage({ status: null, message: "dial tcp: i/o timeout" }), true);
    assert.equal(isOutage({ status: null, message: "read: connection reset by peer" }), true);
  });

  it("counts auth, permission, not-found and unknown failures as configuration errors", () => {
    for (const status of [400, 401, 403, 404, 422]) assert.equal(isOutage({ status, message: "" }), false, String(status));
    assert.equal(isOutage({ status: null, message: "gh: To use GitHub CLI in a GitHub Actions workflow, set the GH_TOKEN environment variable." }), false);
    assert.equal(isOutage(undefined), false);
  });
});

describe("evaluate CLI", () => {
  it("exits 1 and writes the blocking alert to the step summary", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "security-gate-test-"));
    try {
      const summary = path.join(dir, "summary.md");
      const r = spawnSync(process.execPath, [scriptPath, "evaluate"], {
        encoding: "utf8",
        env: {
          PATH: process.env.PATH,
          GITHUB_STEP_SUMMARY: summary,
          MODE: "enforce",
          THRESHOLD: "high",
          ALERT_TYPES: "dependabot,secret-scanning",
          ON_MISSING_CODE_SCANNING: "fail",
          REF: "main",
          SHA,
          DEPENDABOT_RESULT: JSON.stringify(ok([{ number: 12, severity: "critical", package: "tar" }])),
          SECRET_SCANNING_RESULT: JSON.stringify(ok()),
          COLLECT_RESULT: "success",
        },
      });
      assert.equal(r.status, 1, r.stdout + r.stderr);
      assert.match(r.stdout, /::error::Dependabot alert #12/);
      assert.match(readFileSync(summary, "utf8"), /Security gate: blocked[\s\S]*#12 \| critical \| tar/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("fails open when the collect job failed without producing results", () => {
    const r = spawnSync(process.execPath, [scriptPath, "evaluate"], {
      encoding: "utf8",
      env: {
        PATH: process.env.PATH,
        MODE: "enforce",
        THRESHOLD: "high",
        ALERT_TYPES: "secret-scanning",
        ON_MISSING_CODE_SCANNING: "fail",
        REF: "refs/heads/main",
        SHA,
        COLLECT_RESULT: "failure",
      },
    });
    assert.equal(r.status, 0, r.stdout + r.stderr);
    assert.match(r.stdout, /::warning::Not checked \(GitHub outage\): Secret scanning: the collect job did not complete \(result 'failure'\)/);
  });

  it("treats a collect that reports success without completing as failed", () => {
    // continue-on-error can turn a failed collect's result into success.
    const r = spawnSync(process.execPath, [scriptPath, "evaluate"], {
      encoding: "utf8",
      env: {
        PATH: process.env.PATH,
        MODE: "enforce",
        THRESHOLD: "high",
        ALERT_TYPES: "secret-scanning",
        ON_MISSING_CODE_SCANNING: "fail",
        REF: "refs/heads/main",
        SHA,
        COLLECT_RESULT: "success",
      },
    });
    assert.equal(r.status, 0, r.stdout + r.stderr);
    assert.match(r.stdout, /Not checked \(GitHub outage\): Secret scanning: the collect job did not complete/);
  });
});

describe("api_error in security-gate.yml mirrors isOutage", () => {
  const yml = readFileSync(path.join(__dirname, "..", ".github", "workflows", "security-gate.yml"), "utf8");
  it("declares the same OUTAGE_PATTERN", () => {
    const m = yml.match(/^\s*OUTAGE_PATTERN='([^']*)'$/m);
    assert.ok(m, "OUTAGE_PATTERN missing from security-gate.yml");
    assert.equal(m[1], OUTAGE_PATTERN);
  });
  it("classifies messages the same way as isOutage", () => {
    const start = yml.indexOf("          OUTAGE_PATTERN=");
    const end = yml.indexOf("          config_error()");
    const fn = yml.slice(start, end).replace(/^ {10}/gm, "");
    const cases = [
      ["Server Error (HTTP 502)", { status: 502 }],
      ["rate limited (HTTP 429)", { status: 429 }],
      ["Not Found (HTTP 404)", { status: 404 }],
      ["Forbidden (HTTP 403)", { status: 403 }],
      ["timed out after 180 seconds", { status: null }],
      ["dial tcp: i/o timeout", { status: null }],
      ["read: connection reset by peer", { status: null }],
      ["unexpected EOF", { status: null }],
      ["gh: To use GitHub CLI in a GitHub Actions workflow, set the GH_TOKEN environment variable.", { status: null }],
      ["jq: error: Cannot index string", { status: null }],
      ["", { status: null }],
    ];
    for (const [message, res] of cases) {
      const r = spawnSync("bash", ["-c", `${fn}\napi_error "$1"`, "x", message], { encoding: "utf8" });
      assert.equal(r.status, 0, r.stderr);
      const got = JSON.parse(r.stdout).infra === true;
      assert.equal(got, isOutage({ ...res, message }), message);
    }
  });
});

it("a gh call timeout message is classified as an outage", async () => {
  const { isOutage, GH_CALL_TIMEOUT_MS } = await import("./security-gate.mjs");
  assert.ok(GH_CALL_TIMEOUT_MS > 0);
  assert.ok(isOutage({ ok: false, status: null, message: `gh api timed out after ${GH_CALL_TIMEOUT_MS} ms` }));
});

describe("alert projection in security-gate.yml fails closed", () => {
  const yml = readFileSync(path.join(__dirname, "..", ".github", "workflows", "security-gate.yml"), "utf8");
  const start = yml.indexOf("          result() {");
  const end = yml.indexOf("          # Prints the slurped pages");
  const fns = yml.slice(start, end).replace(/^ {10}/gm, "");
  // The exact filters the workflow uses, so this exercises the real projections.
  const filterOf = (label) => {
    const m = new RegExp(`project "${label}" "\\$body" '([^']*)'`).exec(yml);
    assert.ok(m, `projection for ${label} missing`);
    return m[1];
  };
  const run = (label, body) => {
    const r = spawnSync("bash", ["-c", `${fns}\nproject "$1" "$2" "$3"`, "x", label, body, filterOf(label)], { encoding: "utf8" });
    assert.equal(r.status, 0, r.stderr);
    return JSON.parse(r.stdout);
  };
  for (const label of ["Dependabot alerts", "secret scanning alerts"]) {
    it(`projects a valid ${label} listing as ok`, () => {
      const r = run(label, JSON.stringify([[{ number: 1, html_url: "u" }]]));
      assert.equal(r.status, "ok");
      assert.equal(r.alerts.length, 1);
    });
    for (const [name, body] of [["unparseable", "not json"], ["wrong shape", JSON.stringify({ message: "x" })], ["empty", ""]]) {
      it(`fails closed on a ${name} ${label} listing`, () => {
        const r = run(label, body);
        assert.equal(r.status, "error");
        assert.notEqual(r.infra, true);
        assert.deepEqual(r.alerts, []);
      });
    }
  }
  it("does not turn an explicitly empty alert list into a clean result", () => {
    const r = spawnSync("bash", ["-c", `${fns}\nresult ok "" ""`], { encoding: "utf8" });
    assert.ok(!/"status":"ok"/.test(r.stdout), r.stdout);
  });
});
