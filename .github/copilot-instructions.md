# Review guide for nano-bpm

This is the one review guide for this repo. Copilot and every nano-workforce reviewer read it.

## What failure means here — always Important
- Lost or corrupted durable state: a journal record that no longer replays, or replay that silently drops or rewinds instead of rejecting.
- Non-determinism in the engine: output that depends on seed, platform, map iteration order or wall-clock time.
- Zeebe/Camunda parity breaks: token semantics, FEEL results or API responses that diverge from the reference engine.
- A panic, `unwrap`/`expect`, unchecked index or overflow in engine-core kernels, which must stay total.
- A wedged process instance or job: a wait with no path forward, or a stuck lock or lease.
- A fail-open guard: a security, auth, validation or CI gate that passes when its check errors.
- A broken public contract: REST/gRPC API, client SDKs, npm/JVM packages or the WASM surface (`surface_parity.rs`).
- A test that passes only on retry. Intermittent failures are defects, never "flaky".

## How to report a finding
- Every behaviour claim needs `file:line` evidence and a concrete failing input or scenario.
- If the bug is one instance of a pattern, say so and name the pattern, so the whole class gets fixed.
- Start a style or naming comment with `Nit:`.

## Skip — required CI gates already enforce these
- Formatting only (rustfmt pinned nightly, `make fmt-check`) and clippy lints: do not restate what these gates report.
- Generated files (`generated/`, `generated-console/`, `server/src/stub_impls.rs`, `server/src/response_contract_schema.json`, `engine-wasm/pkg/`, `dist/`) and lockfiles.
- Tests, dependency audits, determinism cells, parity/conformance suites and Kani proofs do **not** replace review: several are optional, nightly or path-filtered, so a change may run none of them. Always review semantic correctness of changed code.

## Nits
- Style and naming are nits: at most 5 per review, and only on the first review of a PR.
- Nits beyond that cap are declined with a pointer to this guide.

## Re-review
- Review only the delta since your last review.
- Don't re-raise a point already resolved, or declined with a rationale.
