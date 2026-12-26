// Discovery shim for the DefinitionFilters component tests. Node's default
// `--test` glob (`**/*.test.ts`, …) does not include `.test.tsx`, so the
// suite in `DefinitionFilters.test.tsx` would be silently skipped by
// `npm test` and console CI without this entry point.
import "./DefinitionFilters.test.tsx";
