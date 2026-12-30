import { SectionLabel } from "@nanobpm/process-explorer/ui";
import { DEFAULT_API_DIR, readApiBinding } from "@nanobpm/nano-app-schema";

/// The app's OpenAPI surface as the Urban runtime resolves it (ADR 0058/0059):
/// `api: { enabled: true }` shows the conventional `openapi.yaml`. Renders
/// nothing when the manifest declares no API surface.
export function ApiBindingSection({ manifest }: { manifest: unknown }) {
  const binding = readApiBinding(manifest);
  if (!binding) return null;
  return (
    <section className="mb-5">
      <SectionLabel>API</SectionLabel>
      <ul className="space-y-1 text-sm">
        <li>
          <span className="text-fg-muted">OpenAPI spec: </span>
          <code className="text-accent">{binding.spec}</code>
        </li>
        <li>
          <span className="text-fg-muted">Operation handlers: </span>
          <code className="text-accent">{binding.dir ?? DEFAULT_API_DIR}</code>
        </li>
      </ul>
    </section>
  );
}
