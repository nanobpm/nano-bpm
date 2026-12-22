import {readFileSync} from 'node:fs';
import {join, dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {esc} from './escape.mjs';
const here = process.env.NANO_SITE_ROOT || dirname(fileURLToPath(import.meta.url));
// The "Where Nano sits in the landscape" table appears on TWO surfaces: the
// public /architecture#landscape page (below) and the in-app console /stack page
// (server/crates/nano-server-console/src/stack.html, served by the gateway binary). To keep them
// from drifting, both are rendered from ONE data source — website/data/landscape.json
// — by the single renderer here. The console copy is emitted as a checked-in
// derived artifact (server/crates/nano-server-console/src/landscape.gen.html) that the server injects
// into stack.html at serve time; the `schemas` CI job runs this build and a
// `git diff --exit-code` on that artifact, so a stale copy fails the build.
// A hoisted function (not a module-level `const`) so it is callable from the
// top-level `write(architectureHtml())` above without a temporal-dead-zone error.
function landscapeTones() {
  return { yes: "yes", partial: "partial", no: "no" };
}

function loadLandscapeData() {
  const raw = readFileSync(join(here, "data", "landscape.json"), "utf8");
  const data = JSON.parse(raw);
  const tones = landscapeTones();
  const { columns, rows } = data;
  if (!Array.isArray(columns) || columns.length < 2) {
    throw new Error("landscape.json: `columns` must be an array of >= 2 columns");
  }
  if (!Array.isArray(rows) || rows.length === 0) {
    throw new Error("landscape.json: `rows` must be a non-empty array");
  }
  // The first column is the row-header ("Capability"); the rest are compared
  // products. Each row therefore carries one cell per product column.
  const productCount = columns.length - 1;
  rows.forEach((r, ri) => {
    if (typeof r.feature !== "string") {
      throw new Error(`landscape.json: row ${ri} is missing a string \`feature\` label`);
    }
    if (!Array.isArray(r.cells) || r.cells.length === 0) {
      throw new Error(`landscape.json: row ${ri} ("${r.feature}") must have a non-empty \`cells\` array`);
    }
    // Cells may span multiple product columns; the spans must sum to exactly the
    // number of product columns, so no row is under- or over-full (the failure
    // mode this whole single-source design exists to prevent).
    let span = 0;
    r.cells.forEach((cell, ci) => {
      if (typeof cell.text !== "string") {
        throw new Error(`landscape.json: row ${ri} ("${r.feature}"), cell ${ci} needs a string \`text\``);
      }
      if (cell.tone !== undefined && !Object.hasOwn(tones, cell.tone)) {
        throw new Error(
          `landscape.json: row ${ri} ("${r.feature}"), cell ${ci} has invalid tone "${cell.tone}" (expected one of ${Object.keys(tones).join(", ")})`,
        );
      }
      const cs = cell.span ?? 1;
      if (!Number.isInteger(cs) || cs < 1) {
        throw new Error(`landscape.json: row ${ri} ("${r.feature}"), cell ${ci} has an invalid \`span\` (must be a positive integer)`);
      }
      span += cs;
    });
    if (span !== productCount) {
      throw new Error(
        `landscape.json: row ${ri} ("${r.feature}") cells span ${span} column(s) but there are ${productCount} product column(s)`,
      );
    }
  });
  return data;
}

// Render the shared landscape table to HTML. Kept purely data-driven (matching
// the header/body treatment of the /architecture CSS: `table.landscape`,
// `td.feature`, `td.nano`, tone spans) so both surfaces get byte-identical markup.
function landscapeTableHtml() {
  const { columns, rows } = loadLandscapeData();
  const tones = landscapeTones();
  const head = columns
    .map((c) => {
      const cls = c.nano ? ' class="nano"' : "";
      const sub = c.sub ? `<small>${esc(c.sub)}</small>` : "";
      return `          <th scope="col"${cls}>${esc(c.label)}${sub}</th>`;
    })
    .join("\n");
  const body = rows
    .map((r) => {
      const cells = r.cells
        .map((cell) => {
          const attrs =
            (cell.nano ? ' class="nano"' : "") +
            (cell.span && cell.span > 1 ? ` colspan="${cell.span}"` : "");
          const inner = cell.tone
            ? `<span class="${tones[cell.tone]}">${esc(cell.text)}</span>`
            : esc(cell.text);
          return `          <td${attrs}>${inner}</td>`;
        })
        .join("\n");
      return `        <tr>\n          <th scope="row" class="feature">${esc(r.feature)}</th>\n${cells}\n        </tr>`;
    })
    .join("\n");
  return `<table class="landscape">
      <thead>
        <tr>
${head}
        </tr>
      </thead>
      <tbody>
${body}
      </tbody>
    </table>`;
}


export { landscapeTableHtml, landscapeTones };
