// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
  type MockState,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to admin mode and clicks the Databases sidebar link. */
async function navigateToDatabases(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Dashboard"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });


  await page.locator('aside button[title="Databases"]').click();
  await expect(
    page.locator(".breadcrumbs").getByText("Databases"),
  ).toBeVisible();
}

/** Opens the database wizard from the Databases list view. */
async function openCreateWizard(page: Page): Promise<void> {
  await navigateToDatabases(page);
  const main = page.locator("main");
  await expect(main.getByText("No databases", { exact: true }).first()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await main.getByRole("button", { name: "Create database" }).first().click();
  await expect(page).toHaveURL(/#\/databases\/new/);
  await expect(page.locator("#db-name")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Databases", () => {
  test.describe("empty state", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("shows empty state when no databases exist", async ({ page }) => {
      await navigateToDatabases(page);

      await expect(
        page.locator("main").getByText("No databases", { exact: true }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("shows 'Create database' button", async ({ page }) => {
      await navigateToDatabases(page);

      await expect(
        page.locator("main").getByRole("button", { name: "Create database" }).first(),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
    });
  });

  test.describe("database list", () => {
    const stateWithDbs: MockState = {
      ...secondLaunchEmbeddedState,
      databases: [
        { name: "mykvdb", backend: "pebble", status: "open" },
        {
          name: "mytsdb",
          backend: "pebble",
          status: "open",
        },
        { name: "myvdb", backend: "memory", status: "open" },
      ],
    };

    test.use({ mockState: stateWithDbs });

    test("shows database list table with Name, Backend, Status columns", async ({
      page,
    }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      // Table headers.
      await expect(main.locator("th", { hasText: "Name" })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(main.locator("th", { hasText: "Engine" })).toHaveCount(0);
      await expect(main.locator("th", { hasText: "Backend" })).toBeVisible();
      await expect(main.locator("th", { hasText: "Status" })).toBeVisible();
    });

    test("shows correct database names in the table", async ({ page }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      await expect(main.getByText("mykvdb")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(main.getByText("mytsdb")).toBeVisible();
      await expect(main.getByText("myvdb")).toBeVisible();
    });

    test("shows correct backend values", async ({ page }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      await expect(main.getByText("pebble").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(main.getByText("memory")).toBeVisible();
    });

    test("clicking a database row opens DatabaseDetail", async ({ page }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      await expect(main.getByText("mykvdb")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Click the row for mykvdb.
      await main.getByText("mykvdb").click();

      // The detail view renders with a way back and the db name.
      await expect(
        main.getByTestId("database-detail").getByRole("button", { name: "Databases" }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(main.getByText("mykvdb").first()).toBeVisible();
      await expect(page).toHaveURL(/sheet=database-mykvdb/);
    });

    test("back button from detail returns to list", async ({ page }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      await expect(main.getByText("mykvdb")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await main.getByText("mykvdb").click();

      // In the detail view, go back to the list.
      await main.getByTestId("database-detail").getByRole("button", { name: "Databases" }).click();
      await expect(page).not.toHaveURL(/sheet=/);

      // The list should be visible again.
      await expect(main.getByText("mykvdb")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(main.getByText("mytsdb")).toBeVisible();
    });
  });

  test.describe("create database", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("create database opens the database wizard", async ({ page }) => {
      await openCreateWizard(page);
      await expect(page.getByRole("heading", { name: "Database Name & Engine" })).toBeVisible();
    });

    test("the wizard rejects an invalid name and keeps Next disabled", async ({ page }) => {
      await openCreateWizard(page);
      await page.locator("#db-name").fill("my db!");
      await expect(page.getByText(/Name must be lowercase alphanumeric/)).toBeVisible();
      await expect(page.locator("main").getByRole("button", { name: "Next" })).toBeDisabled();
    });

    test("cancel returns to the list without creating", async ({ page }) => {
      await openCreateWizard(page);
      await page.locator("main").getByRole("button", { name: "Cancel" }).click();
      await expect(page).not.toHaveURL(/#\/databases\/new/);
    });

    test("error on database list fetch shows error toast", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Dashboard"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await injectError(page, "DatabaseBinding.List", "database list failed");

      await page.locator('aside button[title="Databases"]').click();

      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(alert.locator("span")).toContainText("database list failed");

      await clearError(page, "DatabaseBinding.List");
    });

  });

  test.describe("drop database", () => {
    const stateWithDb: MockState = {
      ...secondLaunchEmbeddedState,
      databases: [
        { name: "dropme", backend: "pebble", status: "open" },
      ],
    };

    test.use({ mockState: stateWithDb });

    test("drop database from detail view succeeds after confirmation", async ({
      page,
    }) => {
      await navigateToDatabases(page);

      const main = page.locator("main");

      // Click the database row to open detail.
      await expect(main.getByText("dropme")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await main.getByText("dropme").click();

      // Drop asks for confirmation in a dialog first.
      await main.getByTestId("database-drop").click({ timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("database-drop-confirm-confirm")).toBeVisible();
      await page.getByTestId("database-drop-confirm-confirm").click();

      // Success toast.
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText(
        'Database "dropme" dropped',
      );
    });
  });
});
