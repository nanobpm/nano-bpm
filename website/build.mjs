// Builds the static site served at https://nanobpm.io — the canonical home for
// every schema/namespace the project publishes. The site is *generated from the
// in-repo sources of truth on every deploy* (no hand-maintained copies), so a
// published URL can never drift from the artifact it names:
//
//   * https://nanobpm.io/spec-app/nano-app.schema.json  <- spec-app/nano-app.schema.json
//   * https://nanobpm.io/schema/shapes/1.0              <- console/src/moddle/nanoShapes.ts
//
// The output path of each artifact is *derived from its own declared identity*
// (the schema's `$id`, the moddle descriptor's `uri`), and the build asserts
// that identity resolves to this domain — so a stray edit that points an `$id`
// somewhere else fails the build instead of shipping an unresolvable schema.
//
// Run: `node website/build.mjs` (Node 24 — imports the `.ts` moddle
// descriptor directly via built-in type stripping; matches the spec-app CI job).

import { mkdtempSync } from 'node:fs';

import { landscapeTableHtml } from './landscape.mjs';
import { esc } from './escape.mjs';
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import {
  mkdirSync,
  writeFileSync,
  copyFileSync,
  cpSync,
  existsSync,
  readdirSync,
  rmSync,
  readFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";

import { loadVideos, videosSectionHtml } from "./videos.mjs";
import { writeFileAtomic } from "./atomic-write.mjs";
import { DOCS_ROUTE as NANO_CODER_DOCS_ROUTE, renderNanoCoderDocs, resolveNanoCoderDocs } from "./nano-coder-docs.mjs";

const DOMAIN = "nanobpm.io";
const ORIGIN = `https://${DOMAIN}`;

const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = join(here, "..");
// `SITE_OUT_DIR` lets tests build into a private directory: the default
// `_site` is wiped first (rmSync below), so concurrent builds sharing it race.
const outDir = process.env.SITE_OUT_DIR ? resolve(process.env.SITE_OUT_DIR) : join(here, "_site");

/** Resolve a declared identity URI to its on-disk output path under `_site`. */
function outFor(uri, { indexHtml = false } = {}) {
  const u = new URL(uri);
  if (u.origin !== ORIGIN) {
    throw new Error(
      `published identity must live on ${ORIGIN}, got ${uri} (origin ${u.origin}). ` +
        `Migrate the artifact's declared identity onto the owned domain.`,
    );
  }
  const rel = indexHtml ? join(u.pathname, "index.html") : u.pathname;
  return join(outDir, rel);
}

function write(path, contents) {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, contents);
  return path;
}

// --- Drift guard: no tracked file may reference the legacy `.dev` domain ------
// Built from parts so this guard never matches its own source.
const legacyNeedle = ["nanobpm", "dev"].join("\\.");
try {
  const hits = execFileSync(
    "git",
    ["grep", "-nI", "-E", legacyNeedle, "--", ".", ":!website/build.mjs"],
    { cwd: repoRoot, encoding: "utf8" },
  );
  if (hits.trim()) {
    throw new Error(
      `legacy schema domain still referenced in tracked sources — migrate to ${ORIGIN}:\n${hits}`,
    );
  }
} catch (e) {
  // `git grep` exits 1 (no matches) => clean. Any other failure is real.
  if (typeof e.status === "number" && e.status === 1) {
    /* clean */
  } else {
    throw e;
  }
}

rmSync(outDir, { recursive: true, force: true });
mkdirSync(outDir, { recursive: true });

// Whether the bundled docs (console/public/docs) were generated for this build.
// Computed up-front so the landing nav + footer only advertise /docs/ when the
// docs are actually shipped — the artifact-only run of build.mjs skips the
// docs build, and pages.yml (the real deploy) builds them first.
const docsPresent = existsSync(
  join(repoRoot, "console", "public", "docs", "index.html"),
);

// Same graceful pattern for the whitepaper: the console build renders
// docs/whitepaper.md into console/public/whitepaper/index.html; we publish that
// self-contained page verbatim to /whitepaper and only advertise it on builds
// that actually ship it (the artifact-only run skips the console build).
const whitepaperPresent = existsSync(
  join(repoRoot, "console", "public", "whitepaper", "index.html"),
);

// --- nano-coder usage docs -> /nano-coder/docs/ (website-only) ----------------
// Rendered from nanobpm/nano-coder's docs/ at its latest release tag (live fetch,
// vendored-snapshot fallback, fatal fetch failure in CI — see
// website/nano-coder-docs.mjs). Resolved up-front, like `docsPresent`, so the
// nav and the /nano-coder/ page only link the docs on builds that ship them.
// Written straight into _site, never into console/public/docs (/docs/ is the
// gateway-embedded Nano BPM manual).
const nanoCoderDocsVersion = await (async () => {
  const src = await resolveNanoCoderDocs();
  if (!src) return null;
  try {
    let MarkdownIt;
    try {
      ({ default: MarkdownIt } = await import("markdown-it"));
    } catch (e) {
      const msg = `markdown-it not installed for the website build (run \`npm ci --prefix website\`): ${e.message}`;
      if (process.env.CI === "true") throw new Error(msg);
      console.warn(`warning: nano-coder docs: ${msg} — /nano-coder/docs/ omitted`);
      return null;
    }
    const pages = renderNanoCoderDocs({ MarkdownIt, docsDir: src.docsDir, version: src.version, siteOut: outDir });
    if (pages.length === 0) {
      console.warn(`warning: nano-coder docs: ${src.version} docs/ has no pages — /nano-coder/docs/ omitted`);
      return null;
    }
    console.log(`nano-coder docs ${src.version} (${src.source}) at ${NANO_CODER_DOCS_ROUTE} (${pages.length} pages)`);
    return src.version;
  } finally {
    src.cleanup?.();
  }
})();

const published = [];

// --- 1. Urban App manifest JSON Schema (spec-app/nano-app.schema.json) --------
{
  const src = join(repoRoot, "spec-app", "nano-app.schema.json");
  const schema = JSON.parse(readFileSync(src, "utf8"));
  if (!schema.$id) throw new Error(`${src} has no $id`);
  const dest = outFor(schema.$id); // asserts origin === nanobpm.io
  mkdirSync(dirname(dest), { recursive: true });
  copyFileSync(src, dest);
  published.push({
    title: schema.title || "AppManifest",
    url: schema.$id,
    kind: "JSON Schema (draft 2020-12)",
    desc:
      "The Urban App manifest (<code>nano.app.json</code>) — editors fetch this via the " +
      "<code>$schema</code> hint for autocompletion and validation.",
  });
}

// --- 2. Nano composed-shapes BPMN moddle namespace (nanoShapes.ts) ------------
{
  const mod = await import(
    join(repoRoot, "console", "src", "moddle", "nanoShapes.ts")
  );
  const descriptor = mod.nanoShapesModdle ?? mod.default;
  if (!descriptor?.uri) throw new Error("nanoShapes.ts exports no `uri`");
  const dest = outFor(descriptor.uri, { indexHtml: true }); // asserts origin
  write(dest, shapesNamespaceHtml(descriptor));
  published.push({
    title: `${descriptor.name} moddle namespace (${descriptor.prefix}:)`,
    url: descriptor.uri,
    kind: "BPMN moddle extension",
    desc:
      "The <code>nano:</code> extension elements (composed shapes, ADR 0040) that bpmn-js " +
      "serialises into <code>.bpmn</code>. This URI is the XML namespace identifier.",
  });
}

const demoDist = join(here, "demo", "dist");
const demo = existsSync(join(demoDist, "index.html"));
copyFileSync(join(here, "install-copy.mjs"), join(outDir, "install-copy.mjs"));
write(join(outDir, "schemas", "index.html"), schemasHtml(published));

// The console /stack page (served by the gateway binary, NOT part of this site)
// shares its landscape table with /architecture#landscape. Emit that table as a
// checked-in derived artifact the server injects into stack.html at serve time,
// so the single source of truth (website/data/landscape.json) drives both
// surfaces. The `schemas` CI job runs this build then `git diff --exit-code`s the
// artifact, so forgetting to regenerate fails the build instead of shipping drift.
// Likewise the shared Videos section (website/data/videos.json) is rendered into
// the homepage (#videos) AND emitted as a checked-in artifact the server splices
// into landing.html at <!--VIDEOS_SECTION-->. Same CI drift guard as above.
writeFileAtomic(
  join(repoRoot, "server", "crates", "nano-server-console", "src", "videos.gen.html"),
  `<!-- @generated by website/build.mjs from website/data/videos.json — DO NOT EDIT.\n` +
    `     Single source of truth shared with the public nanobpm.io/#videos section.\n` +
    `     Run \`node website/build.mjs\` to regenerate. -->\n` +
    `${videosSectionHtml(loadVideos(join(here, "data", "videos.json")))}\n`,
);

writeFileAtomic(
  join(repoRoot, "server", "crates", "nano-server-console", "src", "landscape.gen.html"),
  `<!-- @generated by website/build.mjs from website/data/landscape.json — DO NOT EDIT.\n` +
    `     Single source of truth shared with the public /architecture#landscape page.\n` +
    `     Run \`node website/build.mjs\` to regenerate. -->\n` +
    `${landscapeTableHtml()}\n`,
);

// --- Bundled documentation site: console/public/docs -> /docs -----------------
// The end-user docs (USERGUIDE.md chunked + the standalone guides, including
// Getting Started with Urban) are generated by console/scripts/build-docs.mjs
// into console/public/docs/*.html — the SAME self-contained pages the gateway
// embeds and serves at a node's /docs. We publish that generated site verbatim
// to nanobpm.io/docs so a change to any doc source flows to both surfaces from
// one renderer (no drift, no second doc-site generator). When the docs have not
// been built (e.g. the zero-dep `schemas` CI drift check runs build.mjs alone),
// /docs is simply omitted — same graceful pattern as the demo dist below.
const docsDist = join(repoRoot, "console", "public", "docs");
if (docsPresent) {
  const docsOut = join(outDir, "docs");
  cpSync(docsDist, docsOut, { recursive: true });
  // The sidebar links between doc pages are extensionless (`/docs/usage`). The
  // in-app gateway resolves those by appending `.html` (see server docs_asset).
  // GitHub Pages does NOT append `.html` for us, so mirror each `<slug>.html`
  // as `<slug>/index.html` — a directory index resolves the extensionless link
  // reliably on Pages (via the standard trailing-slash redirect). `index.html`
  // is skipped (it already serves `/docs/`). The pages are self-contained with
  // only absolute links, so serving from a subdirectory changes nothing.
  for (const entry of readdirSync(docsDist, { withFileTypes: true })) {
    if (!entry.isFile() || !entry.name.endsWith(".html")) continue;
    if (entry.name === "index.html") continue;
    const slug = entry.name.slice(0, -".html".length);
    const dir = join(docsOut, slug);
    mkdirSync(dir, { recursive: true });
    copyFileSync(join(docsDist, entry.name), join(dir, "index.html"));
  }
}

// --- Bundled whitepaper: console/public/whitepaper -> /whitepaper -------------
// The design paper is rendered from docs/whitepaper.md by
// console/scripts/build-whitepaper.mjs into console/public/whitepaper/index.html
// — the SAME self-contained page the gateway serves at a node's /whitepaper. We
// publish it verbatim so one renderer feeds both surfaces (no drift). Omitted on
// builds that didn't run the console build, exactly like /docs above.
if (whitepaperPresent) {
  cpSync(
    join(repoRoot, "console", "public", "whitepaper"),
    join(outDir, "whitepaper"),
    { recursive: true },
  );
}


if (demo) {
  cpSync(demoDist, join(outDir, "demo"), { recursive: true });
  console.log("landing at / · demo at /demo/ · schema registry at /schemas/");
} else {
  console.log(
    "landing at / · schema registry at /schemas/ · (demo dist not built — /demo/ omitted; run the demo build for the live try-it page)",
  );
}
write(join(outDir, "CNAME"), `${DOMAIN}\n`);
write(join(outDir, ".nojekyll"), ""); // serve paths verbatim, skip Jekyll

console.log(`built _site for ${ORIGIN}:`);
for (const p of published) console.log(`  ${p.url}`);


// Stage Astro separately: its clean build must not wipe the canonical artifacts.
if (!process.argv.includes('--artifacts-only')) {
  process.env.NANO_SITE_ROOT = here;
  process.env.NANO_SITE_FLAGS = JSON.stringify({docsPresent, whitepaperPresent, nanoCoderDocsVersion});
  const stage = mkdtempSync(join(here, 'node_modules', '.nano-astro-'));
  try {
    const {build} = await import('astro');
    await build({
      ...(await import('./astro.config.mjs')).default, configFile: false,
      root: stage, srcDir: join(here, 'src'),
      outDir: join(stage, 'site'), cacheDir: join(stage, 'cache'), logLevel: 'warn',
    });
    cpSync(join(stage, 'site'), outDir, {recursive:true});
  } finally { rmSync(stage, {recursive:true, force:true}); }
}

function page(title, body) {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${esc(title)}</title>
<style>
  :root { color-scheme: light dark; }
  body { font: 16px/1.6 system-ui, sans-serif; max-width: 46rem; margin: 3rem auto; padding: 0 1.25rem; }
  code, pre { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  code { background: color-mix(in srgb, currentColor 10%, transparent); padding: .1em .3em; border-radius: 4px; }
  pre { background: color-mix(in srgb, currentColor 8%, transparent); padding: 1rem; border-radius: 8px; overflow-x: auto; }
  h1 { font-size: 1.6rem; } h2 { font-size: 1.15rem; margin-top: 2rem; }
  a { color: inherit; } .muted { opacity: .7; }
  table { border-collapse: collapse; width: 100%; }
  td, th { text-align: left; padding: .35rem .6rem; border-bottom: 1px solid color-mix(in srgb, currentColor 15%, transparent); vertical-align: top; }
</style>
</head>
<body>
${body}
<hr>
<p class="muted">Served from <a href="/">nanobpm.io</a>.</p>
</body>
</html>
`;
}

function schemasHtml(items) {
  const rows = items
    .map(
      (i) => `<tr>
  <td><a href="${esc(i.url)}"><code>${esc(i.url)}</code></a><br>
      <span class="muted">${esc(i.kind)}</span></td>
  <td>${i.desc}</td>
</tr>`,
    )
    .join("\n");
  return page(
    "nanobpm.io — published schemas",
    `<h1>Published schemas &amp; namespaces</h1>
<p><a href="/">← nanobpm.io</a></p>
<p>The canonical home for the schemas and namespaces published by
Nano. Every URL below is generated from its in-repo source of truth on
each deploy, so it never drifts from the artifact it names.</p>
<table>
<tr><th>Identifier</th><th>Description</th></tr>
${rows}
</table>`,
  );
}

function shapesNamespaceHtml(d) {
  const types = (d.types || [])
    .map((t) => {
      const props = (t.properties || [])
        .map(
          (p) =>
            `<tr><td><code>${esc(p.name)}</code></td><td><code>${esc(
              p.type,
            )}</code>${p.isMany ? " []" : ""}${
              p.isAttr ? ' <span class="muted">(attr)</span>' : ""
            }</td></tr>`,
        )
        .join("");
      const sc = (t.superClass || []).join(", ");
      return `<h2><code>${esc(d.prefix)}:${esc(t.name)}</code></h2>
${sc ? `<p class="muted">extends ${esc(sc)}</p>` : ""}
${props ? `<table><tr><th>property</th><th>type</th></tr>${props}</table>` : "<p class='muted'>(no properties)</p>"}`;
    })
    .join("\n");
  return page(
    `${d.name} shapes namespace — ${d.uri}`,
    `<h1>${esc(d.name)} composed-shapes namespace</h1>
<p>XML namespace <code>${esc(d.uri)}</code> · prefix <code>${esc(d.prefix)}:</code></p>
<p>This is the BPMN <strong>moddle extension</strong> namespace for Nano's composed
shapes (ADR 0040). It is an XML namespace <em>identifier</em>: bpmn-js registers the
descriptor in code (it is not fetched at runtime), but this page documents the
elements a <code>.bpmn</code> may carry under this namespace.</p>
<p>Declare it on the root element:</p>
<pre>&lt;bpmn:definitions xmlns:${esc(d.prefix)}="${esc(d.uri)}" …&gt;</pre>
<h2 class="muted">Element types</h2>
${types}`,
  );
}
