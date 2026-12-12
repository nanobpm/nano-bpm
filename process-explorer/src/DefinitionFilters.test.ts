// #2908: the closed process / version selects must never widen past their
// column — they shrink (min-w-0 max-w-full), truncate the selected label, and
// expose the full value as a `title` tooltip.
import { test } from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { ProcessFilterFields } from "./DefinitionFilters.tsx";

const LONG_ID = "a-very-long-process-definition-id-".repeat(6);

function render(): string {
  return renderToStaticMarkup(
    createElement(ProcessFilterFields, {
      filters: {
        processDefinitionId: LONG_ID,
        processDefinitionVersion: 3,
      } as never,
      processes: [{ processDefinitionId: LONG_ID, name: "Long name" } as never],
      processTotal: 1,
      processPage: 0,
      onProcessPage: () => {},
      processSearch: "",
      onProcessSearch: () => {},
      versions: [{ version: 3 } as never],
      versionTotal: 1,
      versionPage: 0,
      onVersionPage: () => {},
      onChange: () => {},
    }),
  );
}

function selectTag(html: string, label: string): string {
  const m = html.match(new RegExp(`<select[^>]*aria-label="${label}"[^>]*>`));
  assert.ok(m, `select ${label} rendered`);
  return m[0];
}

function classes(tag: string): string[] {
  return (tag.match(/class="([^"]*)"/)?.[1] ?? "").split(/\s+/);
}

test("selects shrink to their column and truncate the selected label", () => {
  const html = render();
  for (const label of ["Process", "Version"]) {
    const cls = classes(selectTag(html, label));
    for (const c of ["min-w-0", "max-w-full", "truncate"]) {
      assert.ok(cls.includes(c), `${label} select has ${c}`);
    }
  }
});

test("the filter row itself can shrink below its content width", () => {
  const m = render().match(/<div[^>]*aria-label="Filter by process"[^>]*>/);
  assert.ok(m);
  const cls = classes(m[0]);
  assert.ok(cls.includes("min-w-0"));
  assert.ok(cls.includes("max-w-full"));
});

test("selects carry the full selected label as a title tooltip", () => {
  const html = render();
  assert.match(
    selectTag(html, "Process"),
    new RegExp(`title="Long name \\(${LONG_ID}\\)"`),
  );
  assert.match(selectTag(html, "Version"), /title="Version 3"/);
});
