# REST request/response conformance suite

A language-agnostic fixture suite every SDK testkit runs against its engine's
transport-free REST driver, `handle(method, path, headersJson, body)` (#992), so
all SDKs observe identical engine behaviour (#997; parallels `urban-testkit`'s
`contract.ts`). The reference runner is
[`engine-wasm/src/sdk_conformance_tests.rs`](../../engine-wasm/src/sdk_conformance_tests.rs),
run in CI against the Rust ABI.

## Versioning

The suite lives alongside `spec/` (which must stay byte-identical to upstream, so
it cannot live inside it). `specCommit` pins the vendored spec commit from
`spec-patches/upstream.json`; a CI test fails until the pin is bumped whenever
`spec/` is re-vendored. `formatVersion` versions the fixture format below; a
runner must refuse a format it does not understand.

## Files

- `suite.json` — the scenarios.
- `order.bpmn` — process `order`: start → service task `charge` (job type
  `charge`) → user task `review` → end.

## Format

```jsonc
{
  "formatVersion": 1,
  "specCommit": "<sha>",
  "resources": { "<name>": "<file relative to suite.json>" },
  "scenarios": [
    { "name": "…", "description": "…", "steps": [ <step> | { "include": "<step name>" } ] }
  ]
}
```

Each scenario runs, in order, on a **fresh engine**. A step:

```jsonc
{
  "name": "unique-across-the-suite",
  "request": { "method": "POST", "path": "/v2/…", "headers": { "content-type": "…" }, "body": "<raw string>" },
  "expect": { "status": 200, "headers": { … }, "body": <shape> | null },
  "capture": { "<var>": "<JSON pointer into the response body>" }
}
```

- `{ "include": "<name>" }` runs the step with that name (defined anywhere in
  the suite) again, verbatim.
- **Substitution** (textual, in `path`, header values, `body` and expected
  strings): `{{resource:<name>}}` → the resource file's content; `${<var>}` → a
  value captured by an earlier step of the same scenario (strings verbatim,
  other JSON values as their JSON text). An unresolved `${…}` is a runner error.
- `expect.status` must equal the response status.
- `expect.headers`: each listed header (name case-insensitive) must equal the
  response header.
- `expect.body`: `null` means the body must be empty; absent means unchecked;
  otherwise the response body must parse as JSON and match the shape.

### Body shapes

- **object** — every listed key must be present and match; extra keys in the
  response are allowed.
- **`{ "$type": "string" | "number" | "boolean" | "object" | "array" | "null" }`**
  — the value has that JSON type (used for engine-assigned keys).
- **array** — the same length, element-wise match.
- **string** — equal after substitution (`${var}` and `{{resource:<name>}}`; see Substitution).
- **number / boolean / null** — equal.
