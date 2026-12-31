// Saving an app's OpenAPI spec shows urban's findings, and saving a corrected
// one clears them (ADR 0059). Only a browser proves the whole path: the editor's
// save, the manifest lookup, and urban's validator loading outside Node.

import { expect, test, type Page } from "@playwright/test";
import {
  assertNoPageCrash,
  resetTourState,
  stubConsoleApi,
  suppressStartupPanel,
} from "./fixtures.ts";
import { PROJECT, clickSave, stubProjectFiles } from "./modelerProject.ts";

const SPEC = "openapi.yaml";
const CLEAN = `openapi: 3.1.0
info: { title: Orders, version: "1.0" }
paths:
  /orders:
    get:
      operationId: listOrders
      responses:
        "200": { description: OK }
`;
const NO_OPERATION_ID = CLEAN.replace("      operationId: listOrders\n", "");
const SYNTAX_ERROR = "openapi: 3.1.0\npaths: [unclosed\n";

/** Serve an Urban app whose files can be read back after a save. */
async function stubApp(page: Page): Promise<Map<string, string>> {
  const files = new Map([
    ["nano.app.json", JSON.stringify({ api: { enabled: true } })],
    [SPEC, CLEAN],
  ]);
  const tree = [...files.keys()].map((f) => ({
    name: f,
    path: f,
    kind: "file",
  }));
  await page.route(`**/console/api/projects/${PROJECT}`, async (route) => {
    const res = {
      config: {
        name: PROJECT,
        description: "",
        deployTarget: "http://localhost:8080",
        main: "main.ts",
        lang: "node",
        app: "console",
      },
      files: tree,
      rootPath: `/tmp/${PROJECT}`,
      runState: {
        status: "stopped",
        pid: null,
        startedAtMs: null,
        lastError: null,
        compiling: false,
      },
      appUi: { enabled: true },
      runnable: true,
      missingToolchain: null,
      nodeAvailable: true,
      urbanAvailable: false,
      platforms: [],
    };
    await route.fulfill({ json: res });
  });
  await page.route(
    new RegExp(`/console/api/projects/${PROJECT}/file\\?`),
    (route) => {
      const path =
        new URL(route.request().url()).searchParams.get("path") ?? "";
      if (route.request().method() === "PUT") {
        files.set(path, route.request().postData() ?? "");
        return route.fulfill({ json: { path, bytes: 0 } });
      }
      const body = files.get(path);
      return body === undefined
        ? route.fulfill({ status: 404, body: "no such file" })
        : route.fulfill({ contentType: "text/plain", body });
    },
  );
  return files;
}

/** Replace the open editor's text, save it, and check what was written. */
async function saveText(
  page: Page,
  files: Map<string, string>,
  text: string,
): Promise<void> {
  await page.locator(".monaco-editor .view-lines").first().click();
  // Not ControlOrMeta: "Desktop Chrome" reports Windows on every host, so Monaco
  // binds select-all to Control even when the test runs on macOS.
  await page.keyboard.press("Control+A");
  // Paste, because Monaco auto-indents and auto-closes typed text, which would
  // change the document under test.
  await page.evaluate((pasted) => {
    const clipboardData = new DataTransfer();
    clipboardData.setData("text/plain", pasted);
    document.activeElement?.dispatchEvent(
      new ClipboardEvent("paste", {
        clipboardData,
        bubbles: true,
        cancelable: true,
      }),
    );
  }, text);
  await clickSave(page);
  expect(files.get(SPEC)).toBe(text);
}

test("saving an app's OpenAPI spec shows urban's findings until they are fixed", async ({
  page,
}) => {
  // The dev server compiles the lazy editor chunk on first use, which alone can
  // take most of the default 30s.
  test.setTimeout(90_000);
  const noCrash = assertNoPageCrash(page);
  await stubConsoleApi(page, { projects: [{ name: PROJECT, lang: "node" }] });
  await stubProjectFiles(page, "");
  const files = await stubApp(page);
  await resetTourState(page);
  await suppressStartupPanel(page);
  await page.goto(`projects/${PROJECT}`);
  await page.getByText(SPEC, { exact: true }).first().click();
  // The editor is a lazy chunk the dev server compiles on first use.
  await expect(
    page.locator(".monaco-editor .view-lines").first(),
  ).toContainText("listOrders", { timeout: 30_000 });

  const result = page.getByRole("status", { name: "OpenAPI spec check" });
  await expect(result).toBeEmpty();

  await saveText(page, files, SYNTAX_ERROR);
  await expect(result).toContainText("unreadable OpenAPI spec");

  await saveText(page, files, NO_OPERATION_ID);
  await expect(result).toContainText("1 problem");
  await expect(result).toContainText("operationId");
  await expect(result).not.toContainText("unreadable");

  await saveText(page, files, CLEAN);
  await expect(result).toHaveText("No problems in the saved OpenAPI spec.");
  noCrash();
});
