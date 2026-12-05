// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import {
  test,
  expect,
  secondLaunchEmbeddedState,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

const batchState = {
  ...secondLaunchEmbeddedState,
  databases: [
    { name: "batch-db", backend: "pebble", status: "open" },
  ],
};

/** Navigate to Batch view and click the Import tab. */
async function navigateToImport(page: import("@playwright/test").Page): Promise<void> {
  await page.goto("/");
  const sidebar = page.locator("aside");
  await sidebar.getByText("batch-db").click();
  await expect(page.locator(".breadcrumbs").getByText("batch-db", { exact: false })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.getByRole("tablist", { name: "Database tools" }).getByText("Batch", { exact: true }).click();
  // Open the import wizard (?sheet=import).
  await page.getByRole("button", { name: "Import data" }).click();
  await expect(page.getByTestId("batch-import-sheet")).toBeVisible();
}

function sheet(page: import("@playwright/test").Page) {
  return page.getByTestId("batch-import-sheet");
}

/** Fills the source step and moves to the mapping step. */
async function toMapping(page: import("@playwright/test").Page, path: string): Promise<void> {
  await page.locator("#import-file-path").fill(path);
  await page.getByTestId("import-next").click();
  await expect(page.getByTestId("import-step-mapping")).toBeVisible();
}

/** Fills the mapping step and moves to the target step. */
async function toTarget(page: import("@playwright/test").Page, path: string, key: string): Promise<void> {
  await toMapping(page, path);
  await page.locator("#import-key-field").fill(key);
  await page.getByTestId("import-next").click();
  await expect(page.getByTestId("import-step-target")).toBeVisible();
}

test.describe("Batch import wizard", () => {
  test.use({ mockState: batchState });

  test("the wizard has a deep link and walks source, mapping and target", async ({ page }) => {
    await navigateToImport(page);
    await expect(page).toHaveURL(/sheet=import/);

    await expect(page.locator("#import-file-path")).toBeVisible();
    await expect(page.locator("#import-format")).toBeVisible();

    await toMapping(page, "/data/records.csv");
    await expect(page.locator("#import-key-field")).toBeVisible();
    await expect(sheet(page).getByRole("radio", { name: "Entire row" })).toBeVisible();
    await expect(sheet(page).getByRole("radio", { name: "Specific field" })).toBeVisible();

    await page.locator("#import-key-field").fill("id");
    await page.getByTestId("import-next").click();
    await expect(sheet(page).getByRole("radio", { name: "Raw KV" })).toBeVisible();
    await expect(sheet(page).getByRole("radio", { name: "Collection", exact: true })).toBeVisible();
    await expect(page.getByTestId("import-skip-header")).toBeVisible();
    await expect(page.getByTestId("import-transactional")).toBeVisible();
    await expect(page.getByTestId("import-run")).toBeEnabled();

    await sheet(page).getByRole("button", { name: "Back" }).click();
    await expect(page.locator("#import-key-field")).toHaveValue("id");
  });

  test("a deep link opens the wizard", async ({ page }) => {
    await navigateToImport(page);
    await page.reload();
    await expect(sheet(page)).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("format dropdown is populated from availableImportFormats", async ({ page }) => {
    await navigateToImport(page);
    const formatSelect = page.locator("#import-format");
    await expect(formatSelect).toBeVisible({ timeout: LOAD_TIMEOUT });
    for (const fmt of ["auto", "csv", "json", "ndjson", "yaml", "archive"]) {
      await expect(formatSelect.locator(`option[value="${fmt}"]`)).toBeAttached();
    }
  });

  test("Next refuses an empty file path", async ({ page }) => {
    await navigateToImport(page);
    await page.getByTestId("import-next").click();
    await expect(page.getByText("Enter a file path to import.")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("import-step-source")).toBeVisible();
  });

  test("empty key field shows warning and stays on the mapping", async ({ page }) => {
    await navigateToImport(page);
    await toMapping(page, "/data/records.csv");
    await page.getByTestId("import-next").click();
    await expect(page.getByText("Key field is required.")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("import-step-mapping")).toBeVisible();
  });

  test("Value field appears only for a specific field", async ({ page }) => {
    await navigateToImport(page);
    await toMapping(page, "/data/records.csv");
    await expect(page.locator("#import-value-field")).toHaveCount(0);
    await sheet(page).getByRole("radio", { name: "Specific field" }).click();
    await expect(page.locator("#import-value-field")).toBeVisible();
  });

  test("Collection fields appear when the collection target is selected", async ({ page }) => {
    await navigateToImport(page);
    await toTarget(page, "/data/records.csv", "id");
    await expect(page.locator("#import-database")).toHaveCount(0);
    await sheet(page).getByRole("radio", { name: "Collection", exact: true }).click();
    await expect(page.locator("#import-database")).toBeVisible();
    await expect(page.locator("#import-collection")).toBeVisible();
  });

  test("successful import shows result summary with zero failures", async ({ page }) => {
    await navigateToImport(page);
    await toTarget(page, "/data/records.json", "id");
    await page.getByTestId("import-run").click();

    await expect(page.locator('[role="alert"]').getByText(/Imported 3 of 3/)).toBeVisible({ timeout: 5_000 });
    await expect(sheet(page).getByRole("heading", { name: "Import results" })).toBeVisible();
    await expect(page.getByTestId("import-result-summary")).toHaveText(/Imported\s+3\s+of\s+3\s+records/);
    await expect(page.getByTestId("import-error-table")).toHaveCount(0);
  });

  test("import with failures shows error table", async ({ page }) => {
    await navigateToImport(page);

    await page.evaluate(() => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          BatchBinding: Record<string, (...args: unknown[]) => Promise<unknown>>;
        };
      };
      go.main.BatchBinding.ImportFile = async () => ({
        total: 5,
        succeeded: 3,
        failed: 2,
        errors: [
          { row: 2, key: "bad-key-1", message: "duplicate key" },
          { row: 4, key: "bad-key-2", message: "value too large" },
        ],
      });
    });

    await toTarget(page, "/data/records.csv", "id");
    await page.getByTestId("import-run").click();

    await expect(page.locator('[role="alert"]').getByText(/3 of 5/)).toBeVisible({ timeout: 5_000 });
    await expect(sheet(page).getByRole("heading", { name: "Import errors" })).toBeVisible();
    const table = page.getByTestId("import-error-table");
    await expect(table.getByText("duplicate key")).toBeVisible();
    await expect(table.getByText("value too large")).toBeVisible();
  });

  test("empty collection name shows warning without calling import", async ({ page }) => {
    await navigateToImport(page);
    await toTarget(page, "/data/records.csv", "id");
    await sheet(page).getByRole("radio", { name: "Collection", exact: true }).click();
    await expect(page.locator("#import-collection")).toHaveValue("");

    await page.getByTestId("import-run").click();

    await expect(page.getByText("Collection is required for a collection import.")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("import-result")).toHaveCount(0);
  });

  test("Reset clears the wizard back to the source step", async ({ page }) => {
    await navigateToImport(page);
    await toMapping(page, "/data/records.json");
    await page.locator("#import-key-field").fill("id");

    await sheet(page).getByRole("button", { name: "Reset" }).click();

    await expect(page.locator("#import-file-path")).toHaveValue("");
    await page.locator("#import-file-path").fill("/data/x.json");
    await page.getByTestId("import-next").click();
    await expect(page.locator("#import-key-field")).toHaveValue("");
  });

  test("closing the wizard returns to the operations builder", async ({ page }) => {
    await navigateToImport(page);
    await page.keyboard.press("Escape");
    await expect(sheet(page)).toBeHidden();
    await expect(page).not.toHaveURL(/sheet=import/);
    await expect(page.getByText("Batch operations (0)")).toBeVisible();
    await expect(page.getByText("No operations defined")).toBeVisible();
  });
});
