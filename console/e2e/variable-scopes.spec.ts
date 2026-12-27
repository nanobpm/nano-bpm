// Variables panel scope guard (#4583): the panel shows one scope at a time,
// global by default, and an element or a Process Trace row selects another. The
// pure rules are unit-tested in `variableScopes.ts`; this proves the wiring on a
// real diagram. Fixed keys and no gateway, so nothing here waits on timing.

import { expect, test, type Page } from "@playwright/test";
import type { ElementInstance, InstanceDetail } from "../src/gen";
import {
  assertNoPageCrash,
  makeInstance,
  makeInstanceDetail,
  resetTourState,
  stubConsoleApi,
  stubInstanceGraph,
  suppressStartupPanel,
} from "./fixtures.ts";

const KEY = "2251799813700010";
const OTHER_KEY = "2251799813700020";

const run = (
  key: string,
  element_id: string,
  extra: Partial<ElementInstance> = {},
): ElementInstance => ({
  key,
  element_id,
  element_name: null,
  element_type: "SERVICE_TASK",
  state: "Active",
  start_date_ms: 0,
  parent_scope_key: null,
  ...extra,
});

const VARIABLES = [
  { name: "orderId", value: '"A-1"', scope_key: KEY },
  { name: "Amount", value: "42", scope_key: KEY },
  { name: "note", value: '"first"', scope_key: "101" },
  { name: "note", value: '"second"', scope_key: "102" },
];
const RUNS = [
  run("100", "Start_1", { element_type: "START_EVENT", state: "Completed" }),
  run("101", "Task_1", { element_name: "Review PR", state: "Completed" }),
  run("102", "Task_1", { element_name: "Review PR" }),
];

/** Opens the instance. Returns its detail: with `live`, a change to it reaches
 * the page on the next live refresh, which the short `retry` keeps coming. */
async function open(
  page: Page,
  overrides: Partial<Omit<InstanceDetail, "instance">>,
  { withModel = true, live = false } = {},
): Promise<InstanceDetail> {
  const detail = makeInstanceDetail(
    makeInstance({ key: KEY, process_id: "scoped" }),
    {
      variables: VARIABLES,
      element_instances: RUNS,
      element_instances_total: RUNS.length,
      ...overrides,
    },
  );
  await stubConsoleApi(page);
  if (live) {
    await page.route("**/console/api/stream", (route) =>
      route.fulfill({
        contentType: "text/event-stream",
        body: 'retry: 200\nevent: instances\ndata: {"position":1,"active":1}\n\n',
      }),
    );
  }
  await stubInstanceGraph(page, [
    detail,
    makeInstanceDetail(makeInstance({ key: OTHER_KEY, process_id: "other" })),
  ]);
  if (!withModel) {
    await page.route("**/v2/process-definitions/*/xml", (route) =>
      route.fulfill({ status: 404, body: "no xml" }),
    );
  }
  await resetTourState(page);
  await suppressStartupPanel(page);
  await page.goto(`explorer?instance=${KEY}`);
  await expect(page.getByRole("heading", { name: "Global" })).toBeVisible();
  return detail;
}

const element = (page: Page, id: string) =>
  page.locator(`.djs-element[data-element-id="${id}"]`).first();
const cell = (page: Page, text: string) =>
  page.getByRole("cell", { name: text, exact: true });

test.describe("variable scopes", () => {
  test("global by default, with a count of hidden locals and a name filter", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await open(page, {});
    await expect(cell(page, "orderId")).toBeVisible();
    await expect(cell(page, "note")).toHaveCount(0);
    await expect(page.getByText("2 local variables hidden")).toBeVisible();

    await page.getByLabel("Filter variables by name").fill("AMOUNT");
    await expect(cell(page, "Amount")).toBeVisible();
    await expect(cell(page, "orderId")).toHaveCount(0);
    noCrash();
  });

  test("an element with several runs shows one run at a time", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await open(page, {});
    await element(page, "Task_1").click();

    await expect(
      page.getByRole("heading", { name: "Local to Review PR" }),
    ).toBeVisible();
    await expect(element(page, "Task_1")).toHaveClass(/nano-selected/);
    await expect(page.getByText(/has several runs/)).toBeVisible();
    await expect(cell(page, "note")).toHaveCount(0);

    const picker = page.getByRole("combobox", { name: "Run", exact: true });
    await expect(picker.locator("option")).toContainText([
      "Choose a run",
      "Run 1 of 2",
      "Run 2 of 2",
    ]);
    await picker.selectOption("102");
    await expect(cell(page, "note")).toHaveCount(1);
    await expect(page.getByText('"second"')).toBeVisible();
    await expect(page.getByText('"first"')).toHaveCount(0);

    await page.getByRole("button", { name: "Show global" }).click();
    await expect(page.getByRole("heading", { name: "Global" })).toBeVisible();
    await expect(element(page, "Task_1")).not.toHaveClass(/nano-selected/);
    noCrash();
  });

  test("a scope without variables is empty and takes the first one", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await open(page, {
      variables: VARIABLES.slice(0, 2),
      element_instances: [RUNS[0], RUNS[2]],
      element_instances_total: 2,
    });
    await element(page, "Task_1").click();
    await expect(
      page.getByText("This element has no local variables."),
    ).toBeVisible();

    const url = `**/console/api/instances/${KEY}/variables`;
    await page.route(url, (route) => route.fulfill({ status: 204 }));
    await page.getByRole("button", { name: "Add variable" }).click();
    await page.getByPlaceholder("myVariable").fill("fresh");
    await page.getByPlaceholder('42, true, "text"').fill("1");
    const request = page.waitForRequest(url);
    await page.getByRole("button", { name: "Add", exact: true }).click();
    expect((await request).postDataJSON()).toEqual({
      scopeKey: "102",
      variables: { fresh: 1 },
      local: true,
    });
    noCrash();
  });

  test("the selection resets when the Explorer switches instance", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await open(page, {});
    await element(page, "Task_1").click();
    await expect(
      page.getByRole("heading", { name: "Local to Review PR" }),
    ).toBeVisible();

    await page.getByText("other", { exact: true }).first().click();
    await expect(
      page.getByText(new RegExp(`instance ${OTHER_KEY}\\b`)),
    ).toBeVisible();
    await expect(page.getByRole("heading", { name: "Global" })).toBeVisible();
    noCrash();
  });

  test("without element instances, scopes stay reachable by key", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await open(page, {
      element_instances: undefined,
      element_instances_total: undefined,
    });
    await expect(cell(page, "orderId")).toBeVisible();
    await page.getByLabel("Open a local scope").selectOption("101");
    await expect(
      page.getByRole("heading", { name: "Scope 101" }),
    ).toBeVisible();
    await expect(page.getByText('"first"')).toBeVisible();
    noCrash();
  });

  test("without a diagram or a trace, mapped scopes stay reachable", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    // The graph stub already answers 404 for the trace.
    await open(page, {}, { withModel: false });
    const scopes = page.getByLabel("Open a local scope");
    await expect(scopes.locator("option")).toHaveText([
      "Open a scope…",
      "Review PR · Run 1 of 2 (1)",
      "Review PR · Run 2 of 2 (1)",
    ]);
    await expect(element(page, "Task_1")).toHaveCount(0);
    await scopes.selectOption("102");
    await expect(
      page.getByRole("heading", { name: "Local to Review PR" }),
    ).toBeVisible();
    await expect(page.getByText('"second"')).toBeVisible();
    noCrash();
  });

  test("an element selected before it runs keeps its first run", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    const detail = await open(
      page,
      {
        variables: VARIABLES.slice(0, 2),
        element_instances: [RUNS[0]],
        element_instances_total: 1,
      },
      { live: true },
    );
    await element(page, "Task_1").click();
    await expect(page.getByText(/has not run in this instance/)).toBeVisible();

    detail.variables = VARIABLES.slice(0, 3);
    detail.element_instances = [RUNS[0], run("101", "Task_1")];
    detail.element_instances_total = 2;
    await expect(page.getByText('"first"')).toBeVisible();
    await page.getByRole("button", { name: "Add variable" }).click();
    await page.getByPlaceholder("myVariable").fill("draft");

    detail.variables = VARIABLES;
    detail.element_instances = [
      RUNS[0],
      run("101", "Task_1"),
      run("102", "Task_1"),
    ];
    detail.element_instances_total = 3;
    const picker = page.getByRole("combobox", { name: "Run", exact: true });
    await expect(picker).toHaveValue("101");
    await expect(page.getByText('"first"')).toBeVisible();
    await expect(page.getByPlaceholder("myVariable")).toHaveValue("draft");
    noCrash();
  });

  test("a run that ends during an edit turns the row read-only", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    const detail = await open(page, {}, { live: true });
    await element(page, "Task_1").click();
    await page
      .getByRole("combobox", { name: "Run", exact: true })
      .selectOption("102");
    await page.getByRole("button", { name: "Edit", exact: true }).click();
    await expect(page.getByRole("button", { name: "Save" })).toBeVisible();

    detail.element_instances = [
      ...RUNS.slice(0, 2),
      { ...RUNS[2], state: "Completed" },
    ];
    await expect(page.getByText(/its variables are read-only/)).toBeVisible();
    await expect(page.getByRole("button", { name: "Save" })).toHaveCount(0);
    await expect(page.getByText('"second"')).toBeVisible();
    noCrash();
  });
});
