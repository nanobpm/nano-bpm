// The manifest `api` binding reader (ADR 0058 / ADR 0059): decides whether an app
// declares an OpenAPI surface, and which spec and delegate directory it uses. The
// console reads the binding through this, never `manifest.api.spec` directly, so a
// defaulted `api: { enabled: true }` resolves as it does in the Urban runtime.
// The conventional paths come from the schema's own `default`s. Pure and browser-safe.

import schema from "../nano-app.schema.json" with { type: "json" };

const properties = schema.$defs.apiBinding.properties;

/** The conventional spec path when the binding omits `spec` (`openapi.yaml`). */
export const DEFAULT_API_SPEC: string = properties.spec.default;

/** The conventional delegate directory when the binding omits `dir`. */
export const DEFAULT_API_DIR: string = properties.dir.default;

/** An `api` binding with its defaults applied. The manifest's own shape is `ApiBinding`. */
export interface ResolvedApiBinding {
  spec: string;
  dir?: string;
  validateResponses?: "dev" | "always" | "never";
  eject?: boolean;
  /** Human API docs: `true` (the default) → the standard route, `false` → off, a string → a custom route. */
  docs?: boolean | string;
}

const trimmed = (value: unknown): string | undefined =>
  typeof value === "string" && value.trim().length > 0 ? value.trim() : undefined;

/**
 * Read the `api` binding from a manifest, or `undefined` when the app declares no
 * API surface. Tolerates an unvalidated manifest.
 *
 * - `{ enabled: true }` → on, with `spec` defaulting to {@link DEFAULT_API_SPEC}.
 * - `{ spec: "…" }` → on.
 * - `{ enabled: false, … }` → off, whatever else is declared.
 * - neither `enabled: true` nor a non-blank `spec` → off.
 */
export function readApiBinding(manifest: unknown): ResolvedApiBinding | undefined {
  const raw: unknown = manifest && typeof manifest === "object" ? Reflect.get(manifest, "api") : undefined;
  if (!raw || typeof raw !== "object") return undefined;
  const enabled: unknown = Reflect.get(raw, "enabled");
  if (enabled === false) return undefined;
  const explicitSpec = trimmed(Reflect.get(raw, "spec"));
  if (!explicitSpec && enabled !== true) return undefined;
  const validateResponses: unknown = Reflect.get(raw, "validateResponses");
  const docs: unknown = Reflect.get(raw, "docs");
  return {
    spec: explicitSpec ?? DEFAULT_API_SPEC,
    dir: trimmed(Reflect.get(raw, "dir")),
    validateResponses:
      validateResponses === "dev" || validateResponses === "always" || validateResponses === "never"
        ? validateResponses
        : undefined,
    eject: Reflect.get(raw, "eject") === true,
    docs: docs === false ? false : (trimmed(docs) ?? true),
  };
}
