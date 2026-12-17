// Tests for the responsive-presentation vocabulary (issue #1005) — `node --test`.
// Pure constants/guards, so this runs CI-safe with no browser and no gateway
// (just `node --test`). These lock
// the enum members, the defaults, and the narrowing guards that both consumers
// (the console Page Composer / `pageSchema` and the Urban runtime) bind against.
import { test } from "node:test";
import assert from "node:assert/strict";
import {
  MOBILE_MAX_WIDTH,
  COLUMN_MOBILE_PRIORITIES,
  isColumnMobilePriority,
  NAV_VARIANTS,
  isNavVariant,
  NAV_OVERFLOW_MODES,
  isNavOverflow,
  NAV_ITEM_GROUPS,
  NAV_ITEM_GROUP_DEFAULT,
  isNavItemGroup,
  DATA_GRID_MOBILE_PRESENTATIONS,
  DATA_GRID_MOBILE_PRESENTATION_DEFAULT,
  isDataGridMobilePresentation,
  LAYOUT_MOBILE_VARIANTS,
  LAYOUT_MOBILE_VARIANT_DEFAULT,
  isLayoutMobileVariant,
} from "../src/page-presentation.ts";

test("MOBILE_MAX_WIDTH is the one canonical breakpoint", () => {
  assert.equal(MOBILE_MAX_WIDTH, "640px");
});

test("column mobile priorities are exactly primary|chip|hidden", () => {
  assert.deepEqual([...COLUMN_MOBILE_PRIORITIES], ["primary", "chip", "hidden"]);
  assert.ok(isColumnMobilePriority("chip"));
  assert.ok(!isColumnMobilePriority("nope"));
  assert.ok(!isColumnMobilePriority(undefined));
});

test("nav variants include the launcher cards grid", () => {
  assert.deepEqual([...NAV_VARIANTS], ["bar", "rail", "cards"]);
  assert.ok(isNavVariant("cards"));
  assert.ok(!isNavVariant("grid"));
});

test("nav overflow modes carry menu", () => {
  assert.deepEqual([...NAV_OVERFLOW_MODES], ["menu"]);
  assert.ok(isNavOverflow("menu"));
  assert.ok(!isNavOverflow("hidden"));
});

test("nav item groups default to primary", () => {
  assert.deepEqual([...NAV_ITEM_GROUPS], ["primary", "secondary"]);
  assert.equal(NAV_ITEM_GROUP_DEFAULT, "primary");
  assert.ok(isNavItemGroup(NAV_ITEM_GROUP_DEFAULT));
  assert.ok(!isNavItemGroup("tertiary"));
});

test("dataGrid mobile presentation defaults to cards", () => {
  assert.deepEqual([...DATA_GRID_MOBILE_PRESENTATIONS], ["cards", "table"]);
  assert.equal(DATA_GRID_MOBILE_PRESENTATION_DEFAULT, "cards");
  assert.ok(isDataGridMobilePresentation(DATA_GRID_MOBILE_PRESENTATION_DEFAULT));
  assert.ok(!isDataGridMobilePresentation("list"));
});

test("page mobile layout variants are lockable with a stack default", () => {
  assert.deepEqual([...LAYOUT_MOBILE_VARIANTS], ["stack", "cards"]);
  assert.equal(LAYOUT_MOBILE_VARIANT_DEFAULT, "stack");
  assert.ok(isLayoutMobileVariant(LAYOUT_MOBILE_VARIANT_DEFAULT));
  assert.ok(!isLayoutMobileVariant("grid"));
});

// Page layout knobs (issue #3386, nanobpm/nano-ide#699).
import { readFileSync } from "node:fs";
import {
  PAGE_WIDTHS,
  PAGE_WIDTH_DEFAULT,
  isPageWidth,
  APP_VIEW_HEIGHT_CONTENT,
  isAppViewHeight,
  collectPageLayoutIssues,
} from "../src/page-presentation.ts";

test("page widths are narrow|wide|full, default narrow", () => {
  assert.deepEqual([...PAGE_WIDTHS], ["narrow", "wide", "full"]);
  assert.equal(PAGE_WIDTH_DEFAULT, "narrow");
  assert.ok(isPageWidth("full"));
  assert.ok(!isPageWidth("huge"));
  assert.ok(!isPageWidth(undefined));
});

test("manifest pagesSurface.pageWidth enum is derived-equal to PAGE_WIDTHS", () => {
  const schema = JSON.parse(
    readFileSync(new URL("../nano-app.schema.json", import.meta.url), "utf8"),
  );
  const pw = schema.$defs.pagesSurface.properties.pageWidth;
  assert.deepEqual(pw.enum, [...PAGE_WIDTHS]);
  assert.equal(pw.default, PAGE_WIDTH_DEFAULT);
});

test("appView height accepts content and CSS lengths, rejects %", () => {
  assert.equal(APP_VIEW_HEIGHT_CONTENT, "content");
  for (const ok of ["content", "32rem", "480px", "60vh", "1.5em", "50dvh"]) {
    assert.ok(isAppViewHeight(ok), ok);
  }
  for (const bad of ["50%", "auto", "", "32", "-1px", 32, null]) {
    assert.ok(!isAppViewHeight(bad), String(bad));
  }
});

test("collectPageLayoutIssues accepts valid layout and appView props", () => {
  const doc = {
    layout: { width: "wide", mobile: "stack" },
    nodes: [{ type: "appView", props: { height: "32rem" } }, { type: "appView", props: { fill: true } }],
    mobile: { nodes: [{ type: "appView", props: { height: "content" } }] },
  };
  assert.deepEqual(collectPageLayoutIssues(doc, "home.page.json"), []);
});

test("collectPageLayoutIssues rejects bad width, height and height+fill (incl. mobile.nodes)", () => {
  const doc = {
    layout: { width: "huge" },
    nodes: [{ type: "appView", props: { height: "50%" } }],
    mobile: { nodes: [{ type: "text" }, { type: "appView", props: { height: "10rem", fill: true } }] },
  };
  assert.deepEqual(
    collectPageLayoutIssues(doc, "p").map((i) => i.path),
    ["p: layout.width", "p: nodes[0].props.height", "p: mobile.nodes[1].props"],
  );
  assert.deepEqual(collectPageLayoutIssues({ layout: "wide" }, "p").map((i) => i.path), ["p: layout"]);
  assert.deepEqual(collectPageLayoutIssues([], "p").map((i) => i.path), ["p"]);
});

test("manifest schema validates surfaces.pages.pageWidth", async () => {
  const { default: Ajv } = await import("ajv/dist/2020.js");
  const schema = JSON.parse(
    readFileSync(new URL("../nano-app.schema.json", import.meta.url), "utf8"),
  );
  const ajv = new Ajv({ strict: false });
  const v = ajv.compile({ $defs: schema.$defs, $ref: "#/$defs/pagesSurface" });
  assert.ok(v({ pageWidth: "full" }));
  assert.ok(!v({ pageWidth: "huge" }));
});
