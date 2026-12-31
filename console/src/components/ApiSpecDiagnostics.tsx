import type { ApiSpecCheck } from "../lib/apiSpecDiagnostics";

/// What `urban check` says about the app's OpenAPI spec as last saved. Renders
/// nothing until the spec has been saved and checked.
export function ApiSpecDiagnostics({ check }: { check: ApiSpecCheck | null }) {
  // The live region stays mounted so screen readers announce later results.
  return (
    <div role="status" aria-label="OpenAPI spec check" className="shrink-0">
      {check && <CheckResult check={check} />}
    </div>
  );
}

function CheckResult({ check }: { check: ApiSpecCheck }) {
  if (check.status === "failed") {
    return (
      <p className="border-t border-edge bg-panel px-3 py-2 text-xs text-warn">
        Could not check the OpenAPI spec: {check.reason}
      </p>
    );
  }
  const { findings } = check;
  if (findings.length === 0) {
    return (
      <p className="border-t border-edge bg-panel px-3 py-2 text-xs text-fg-muted">
        No problems in the saved OpenAPI spec.
      </p>
    );
  }
  return (
    <div className="max-h-48 overflow-y-auto border-t border-edge bg-panel px-3 py-2 text-xs">
      <p className="text-fg-muted">
        {findings.length} {findings.length === 1 ? "problem" : "problems"} in
        the saved OpenAPI spec
      </p>
      <ul className="mt-1 space-y-1">
        {findings.map((finding, i) => (
          <li
            key={i}
            className="whitespace-pre-wrap break-words font-mono text-danger"
          >
            {finding}
          </li>
        ))}
      </ul>
    </div>
  );
}
