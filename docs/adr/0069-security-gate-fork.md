# ADR 0069 — Release security gate: fork camunda/sdk-infra's gate, fail closed on our own misconfiguration

Status: **Accepted**, 2026-12-08 (report mode); enforce mode since 2026-12-11
(https://github.com/nanobpm/nano-bpm/issues/2682).
Relates to: issue https://github.com/nanobpm/nano-bpm/issues/2673, upstream
https://github.com/camunda/sdk-infra/blob/1a4d2e5be00d9abddff565b73c64ce954b60e246/.github/workflows/sdk-security-gate.yml,
https://github.com/camunda/sdk-infra/issues/148 (non-Vault token path, declined).

## Context

We want a release to be blocked while nano-bpm has open security alerts: runtime Dependabot
alerts of high severity and above, any secret scanning alert, and code scanning alerts that carry
a security severity. `camunda/sdk-infra`'s reusable `sdk-security-gate.yml` already does this for
the Camunda SDKs, with careful logic for waiting on code scanning to analyse the published commit.

It mints its alert-reading token through Camunda's Vault, which nanobpm cannot reach, and upstream
will not add a non-Vault path (sdk-infra issue 148, closed).

## Decision

### Fork, don't reuse

We fork the workflow, its script and its test into this repo:
`.github/workflows/security-gate.yml`, `scripts/security-gate.mjs`,
`scripts/security-gate.test.mjs`. The gate loads its script from our own checkout.

- **Provenance.** Each forked file starts with a header naming the upstream repo, path and commit
  (`1a4d2e5`), and lists our intentional changes. The commit is recorded once, in
  `scripts/security-gate-upstream.json`; `scripts/security-gate-upstream.test.mjs` fails CI if a
  header names another commit.
- **Drift control.** `.github/workflows/security-gate-upstream-drift.yml` runs weekly, compares the
  upstream files at `camunda/sdk-infra@main` with the pinned commit, and opens or updates one
  tracking issue with the diff (closing it when the pin catches up). Every upstream fix is then
  ported or declined deliberately, and the pin is bumped in the same PR.

Reusing upstream by reference was not possible (Vault). Writing our own gate would discard
upstream's analysis-coverage logic, which is the hard part.

### Token: the nanobpm-release App, no Vault

The `collect` job mints a token with `actions/create-github-app-token` from the `nanobpm-release`
App (`vars.RELEASE_APP_ID`, `secrets.RELEASE_APP_PRIVATE_KEY`; the App id is a repo variable here,
as in every other workflow), requesting only `vulnerability-alerts: read` and
`secret-scanning-alerts: read`. The two-job split stays: the job that holds the App token runs no
checkout and no repository code. No job needs `id-token`.

### Fail closed on our own misconfiguration

Upstream marks Vault, App-token and every API failure `infra: true`, and those fail open: the type
is reported as not checked and does not block. Its workflow header meanwhile says a gate failure
always blocks. We do not copy that contradiction. The rule here, in both the workflow header and
the script:

- **Configuration errors block** (in enforce mode; in report mode they are warnings like every
  finding): a token that cannot be minted (wrong App id or key, App not installed, App lacking a
  requested permission), an HTTP 400/401/403/404/422 from the alert APIs, a bad input. These are
  ours to fix, and failing open on them would silently disable the gate forever.
- **GitHub outages fail open**: HTTP 5xx, 429, a timeout, no HTTP response at all (network), or the
  `collect` job's runner never completing. The summary lists the unchecked types under
  "Not checked (GitHub outage)", so the release operator sees them. Blocking every release on a
  GitHub incident would push operators toward the override; the override exists for hotfixes.

The classification is `isOutage` in `scripts/security-gate.mjs` (code scanning) and `api_error` in
the workflow's collect step (Dependabot, secret scanning), with the same rule; tests cover both
classes.

### Out-of-order analyses are not "moved on"

CodeQL default setup can analyse two pushes to `main` at once and finish the parent's analysis
last (https://github.com/nanobpm/nano-bpm/issues/2684). The ref's alerts follow the newest analysis
per category, so they then describe the parent, and upstream's `movedPast` reports "moved on" and
blocks until the next push is analysed in order. Waiting does not resolve it, and accepting it with
a warning would miss findings new in the commit. We read that category's results from the
commit's **own** analysis instead (SARIF of `GET /code-scanning/analyses/{id}`, unsuppressed
results, severity from the rule's `security-severity`) and add them to the ref's alerts. The union
can only block more than the commit's own alerts would, never less; a failure to read the analysis
fails closed (or open on an outage, as above). A newest analysis of a commit that is not an
ancestor still means the ref moved on. Reported upstream as
https://github.com/camunda/sdk-infra/issues/156; once upstream fixes it, the fix is ported through
the drift process above.

### Wiring and its guard

Every workflow that publishes calls the gate as a `security-gate` job and lists it in the publish
job's `needs`. Tag-triggered callers pass `ref: refs/heads/main` and `sha: ${{ github.sha }}`,
because code scanning does not analyse tags (`assert-release-ref` already proves the tag is on
`main`). They pass the `SECURITY_GATE_OVERRIDE_REASON` / `SECURITY_GATE_OVERRIDE_EXPIRES` repo
variables. `scripts/security-gate-wiring.test.mjs` fails CI if any publishing job (the shared
definition in `scripts/lib-publish-jobs.mjs`, also used by the release-tag guard) does not
transitively need the gate, or uses `!cancelled()`/`always()` without requiring
`needs.security-gate.result == 'success'`.

The gate starts in **report mode**: findings are warnings and publishing proceeds, while existing
alerts are triaged. It switched to enforce on 2026-12-11, once the alerts were triaged
(https://github.com/nanobpm/nano-bpm/issues/2682).

## Consequences

- A release cannot ship without the gate having run; once enforced, not with open alerts.
- We own a fork: upstream fixes reach us only through the weekly drift issue.
- A broken App credential surfaces as a gate error on the next release instead of silently
  disabling the Dependabot and secret scanning checks.
