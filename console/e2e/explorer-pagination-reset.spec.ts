// Explorer resets to page 0 when the process or version filter changes —
// nano-bpm#2880, the component-level follow-up to nano-bpm#2877.
//
// The unit test in DefinitionFilters.test.tsx pins the reset *helper*
// (`shouldResetPageOnFilterChange`). This guard drives the real Explorer in a
// browser: it pages past the first page, changes the Process selector and then
// the Version selector, and asserts both that the next `listInstances` request
// asks for page 0 and that the pager UI shows "Page 1". Dropping a `setPage(0)`
// from Explorer's filter handlers fails it, which the helper test cannot see.

import { expect, test, type Page } from "@playwright/test";
import {
  assertNoPageCrash,
  makeInstance,
  resetTourState,
  stubConsoleApi,
  suppressStartupPanel,
} from "./fixtures.ts";

const TOTAL = 200; // four pages of 50
const PAGE_SIZE = 50;

interface ListRequest {
  page: number;
  processDefinitionId: string | null;
  processDefinitionVersion: string | null;
}

/**
 * Stub the instance list (paged, `TOTAL` items) and the process/version
 * selector sources, recording every `listInstances` request's query.
 */
async function stubPagedExplorer(page: Page): Promise<ListRequest[]> {
  const requests: ListRequest[] = [];
  await page.route("**/console/api/**", async (route) => {
    const url = new URL(route.request().url());
    const json = (body: unknown) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify(body),
      });
    if (url.pathname.endsWith("/console/api/instances")) {
      const p = Number(url.searchParams.get("page") ?? "0");
      requests.push({
        page: p,
        processDefinitionId: url.searchParams.get("processDefinitionId"),
        processDefinitionVersion: url.searchParams.get(
          "processDefinitionVersion",
        ),
      });
      const items = Array.from({ length: PAGE_SIZE }, (_, i) =>
        makeInstance({
          key: String(2251799813685000 + p * PAGE_SIZE + i),
          process_id: "order",
        }),
      );
      return json({ items, total: TOTAL, page: p, pageSize: PAGE_SIZE });
    }
    if (url.pathname.endsWith("/console/api/process-definitions")) {
      return json({
        items: [
          {
            processDefinitionId: "order",
            name: "Order",
            latestVersion: 2,
            latestKey: "12",
            versionCount: 2,
          },
          {
            processDefinitionId: "invoice",
            latestVersion: 1,
            latestKey: "21",
            versionCount: 1,
          },
        ],
        total: 2,
        page: 0,
        pageSize: 50,
      });
    }
    if (url.pathname.endsWith("/console/api/process-definition-versions")) {
      return json({
        items: [
          { key: "12", version: 2 },
          { key: "11", version: 1 },
        ],
        total: 2,
        page: 0,
        pageSize: 50,
      });
    }
    return route.fallback();
  });
  return requests;
}

/** Click "Next →" until the pager reads `Page <n> of 4`. */
async function goToPage(page: Page, n: number): Promise<void> {
  for (let i = 1; i < n; i++) {
    await page.getByRole("button", { name: "Next →" }).first().click();
    await expect(page.getByText(`Page ${i + 1} of 4`).first()).toBeVisible();
  }
}

test.describe("Explorer pagination reset on definition filter change", () => {
  test("process and version changes return the list to page 0", async ({
    page,
  }) => {
    const noCrash = assertNoPageCrash(page);
    await stubConsoleApi(page);
    const requests = await stubPagedExplorer(page);
    await resetTourState(page);
    await suppressStartupPanel(page);

    await page.goto("explorer");
    await expect(page.getByText("Page 1 of 4").first()).toBeVisible();

    // Page forward, then pick a process.
    await goToPage(page, 3);
    // The pager renders from local state, so wait for the request itself.
    await expect.poll(() => requests.at(-1)?.page).toBe(2);
    await page.getByLabel("Process", { exact: true }).selectOption("order");
    await expect(page.getByText("Page 1 of 4").first()).toBeVisible();
    await expect
      .poll(() => requests.at(-1))
      .toEqual({
        page: 0,
        processDefinitionId: "order",
        processDefinitionVersion: null,
      });
    // No request ever paired the new filter with the stale page.
    expect(
      requests.filter((r) => r.processDefinitionId === "order" && r.page > 0),
    ).toEqual([]);

    // Page forward again, then pick a version.
    await goToPage(page, 2);
    await expect
      .poll(() => requests.at(-1))
      .toEqual({
        page: 1,
        processDefinitionId: "order",
        processDefinitionVersion: null,
      });
    await page.getByLabel("Version", { exact: true }).selectOption("1");
    await expect(page.getByText("Page 1 of 4").first()).toBeVisible();
    await expect
      .poll(() => requests.at(-1))
      .toEqual({
        page: 0,
        processDefinitionId: "order",
        processDefinitionVersion: "1",
      });
    expect(
      requests.filter((r) => r.processDefinitionVersion === "1" && r.page > 0),
    ).toEqual([]);

    noCrash();
  });
});
