import assert from "node:assert/strict";
import { test } from "node:test";
import { renderToStaticMarkup } from "react-dom/server";
import type { ApiSpecCheck } from "../lib/apiSpecDiagnostics";
import { ApiSpecDiagnostics } from "./ApiSpecDiagnostics.tsx";

const text = (check: ApiSpecCheck | null) =>
  renderToStaticMarkup(<ApiSpecDiagnostics check={check} />).replace(
    /<[^>]*>/g,
    "",
  );

test("lists every finding", () => {
  const shown = text({ status: "checked", findings: ["first", "second"] });
  assert.match(shown, /2 problems/);
  assert.match(shown, /first.*second/);
});

test("a clean spec, a failed check and no check each read differently", () => {
  assert.match(text({ status: "checked", findings: [] }), /No problems/);
  const failed = text({ status: "failed", reason: "HTTP 500" });
  assert.match(failed, /Could not check .*HTTP 500/);
  assert.doesNotMatch(failed, /No problems/);
  assert.equal(text(null), "");
});
