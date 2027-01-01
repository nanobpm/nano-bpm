import { readApiBinding } from "@nanobpm/nano-app-schema";

/// The outcome of checking a just-saved OpenAPI spec. `failed` means the check
/// itself could not run, so it must never be shown as a clean spec.
export type ApiSpecCheck =
  | { status: "checked"; findings: string[] }
  | { status: "failed"; reason: string };

/**
 * One spelling per app-relative path, so `./a\b.yaml` equals `a/b.yaml`. An
 * absolute path is left alone, as urban does, and a leading `..` is kept, so a
 * path outside the project never equals a project file.
 */
function normalizePath(path: string): string {
  if (/^([\\/]|[A-Za-z]:[\\/])/.test(path)) return path;
  const out: string[] = [];
  for (const part of path.split(/[\\/]/)) {
    if (part === ".." && out.length > 0 && out.at(-1) !== "..") out.pop();
    else if (part !== "" && part !== ".") out.push(part);
  }
  return out.join("/");
}

const errorText = (e: unknown) => (e instanceof Error ? e.message : String(e));

/**
 * The findings `urban check` reports for a spec's text, as it words them.
 *
 * The rules and their wording are urban's own (ADR 0059: one validator, no
 * second copy), taken from its browser-safe `@nanobpm/urban/openapi` entry.
 * Loaded on demand: it carries the OpenAPI meta-schemas.
 */
async function specFindings(text: string): Promise<string[]> {
  const openapi = await import("@nanobpm/urban/openapi");
  return openapi.specFindings(text);
}

/**
 * Check a file that was just saved, if it is the OpenAPI spec the app's saved
 * manifest binds. Returns null for any other file. `readManifest` returns the
 * text of `nano.app.json`, or null when the project has none. `findingsOf` is
 * replaceable so a test can make the validator fail to load.
 */
export async function checkSavedApiSpec(
  path: string,
  text: string,
  readManifest: () => Promise<string | null>,
  findingsOf: (text: string) => Promise<string[]> = specFindings,
): Promise<ApiSpecCheck | null> {
  // Until the manifest says which file is the spec, a failure is only worth
  // reporting for a file that could be one, not for every saved source file.
  let maybeSpec = /\.(ya?ml|json)$/i.test(path);
  try {
    const manifest = await readManifest();
    if (manifest == null) return null;
    const binding = readApiBinding(JSON.parse(manifest));
    if (!binding || normalizePath(binding.spec) !== normalizePath(path)) {
      return null;
    }
    maybeSpec = true;
    return { status: "checked", findings: await findingsOf(text) };
  } catch (e) {
    return maybeSpec ? { status: "failed", reason: errorText(e) } : null;
  }
}
