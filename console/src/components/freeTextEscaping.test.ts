// Discovery shim for the free-text escaping tests. Node's default
// `--test` glob (`**/*.test.ts`, …) does not include `.test.tsx`, so the
// escaping regressions and raw-HTML guard in `freeTextEscaping.test.tsx`
// would be silently skipped by `npm test` and console CI without this entry point.
import "./freeTextEscaping.test.tsx";
