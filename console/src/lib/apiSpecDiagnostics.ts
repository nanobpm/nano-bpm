import { readApiBinding } from "@nanobpm/nano-app-schema";

/// The outcome of checking a just-saved OpenAPI spec. `failed` means the check
/// itself could not run, so it must never be shown as a clean spec.
export type ApiSpecCheck =
  | { status: "checked"; findings: string[] }
  | { status: "failed"; reason: string };

/** Split an app-relative path into segments, so `./a\b.yaml` equals `a/b.yaml`. */
function normalizePath(path: string): string {
  const out: string[] = [];
  for (const part of path.split(/[\\/]/)) {
    if (part === "..") out.pop();
    else if (part !== "" && part !== ".") out.push(part);
  }
  return out.join("/");
}

const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e));

/**
 * The findings `urban check` reports for a spec's text, as it words them.
 *
 * The rules are urban's own (ADR 0059: one validator, no second copy). urban
 * only exports them through `@nanobpm/urban/toolkit`, which pulls in Node code,
 * so these two browser-safe modules are imported by file path. That skips the
 * package's `exports`, which is why package.json pins an exact urban version.
 * Loaded on demand: they carry the OpenAPI meta-schemas.
 */
async function specFindings(text: string): Promise<string[]> {
  const [{ parseSpec }, { specIssues }] = await Promise.all([
    import("../../node_modules/@nanobpm/urban/dist/openapi/spec.js"),
    import("../../node_modules/@nanobpm/urban/dist/openapi/validate.js"),
  ]);
  let doc: ReturnType<typeof parseSpec>;
  try {
    doc = parseSpec(text);
  } catch (e) {
    return [`unreadable OpenAPI spec: ${errorText(e)}`];
  }
  return specIssues(doc).map((i) => `${i.message} [${i.rule}]`);
}

/**
 * Check a file that was just saved, if it is the OpenAPI spec the app's saved
 * manifest binds. Returns null for any other file. `readManifest` returns the
 * text of `nano.app.json`, or null when the project has none.
 */
export async function checkSavedApiSpec(
  path: string,
  text: string,
  readManifest: () => Promise<string | null>,
): Promise<ApiSpecCheck | null> {
  try {
    const manifest = await readManifest();
    if (manifest == null) return null;
    const binding = readApiBinding(JSON.parse(manifest));
    if (!binding || normalizePath(binding.spec) !== normalizePath(path)) {
      return null;
    }
    return { status: "checked", findings: await specFindings(text) };
  } catch (e) {
    // Without a manifest we can't tell which file is the spec. Only speak up
    // for files that could be one, not for every saved source file.
    if (!/\.(ya?ml|json)$/i.test(path)) return null;
    return { status: "failed", reason: errorText(e) };
  }
}
