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

/**
 * Tenant quota management tests.
 *
 * These tests exercise the TenantManager list view and TenantDetail quota
 * editor via the mock Wails bindings, covering:
 *   1. The tenant list renders a "Default" badge for tenants without quotas.
 *   2. Clicking a tenant row opens the quota editor with the correct fields.
 *   3. Saving quotas calls UpdateQuotas and shows a success toast.
 *   4. After saving, returning to the list shows a "Custom" badge.
 *
 * The secondLaunchEmbeddedState fixture supplies one pre-seeded tenant:
 *   { id: "default", name: "Default Tenant", quotas: null }
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations and view transitions. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to the Tenants admin section. */
async function navigateToTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Dashboard"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Click "Tenants" in the admin sidebar.
  await page.locator("aside").getByText("Tenants").click();
  await expect(
    page.locator(".breadcrumbs").getByText("Tenants"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/**
 * Navigates to the Tenants admin section, then clicks the first tenant row to
 * open the quota editor.  The caller lands on the "Tenant Quotas" detail view.
 */
async function openQuotaEditor(page: Page): Promise<void> {
  await navigateToTenants(page);
  await page.locator("main").locator("tr").filter({ hasText: "default" }).first().click();
  const sheet = page.getByTestId("tenant-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByRole("tab", { name: "Quotas" }).click();
  await expect(sheet.getByTestId("tenant-quotas")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** The Quotas cell of the default tenant's row in the tenant list. */
function defaultQuotasCell(page: Page) {
  return page.locator("main").locator("tr").filter({ hasText: "default" }).first().getByTestId("tenant-quotas-cell");
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Tenant Quotas", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("tenant list says Default when no quotas are set", async ({ page }) => {
    await navigateToTenants(page);
    await expect(defaultQuotasCell(page)).toHaveText("Default", { timeout: LOAD_TIMEOUT });
  });

  test("tenant sheet copy reflects shipped multi-node raft (regression: no stale 'in development')", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    for (const tab of ["Details", "Quotas", "Entitlements"]) {
      await sheet.getByRole("tab", { name: tab }).click();
      await expect(sheet).not.toContainText("in development");
      await expect(sheet).not.toContainText("single-replica today");
    }
  });

  test("tenant list renders tenant id and name columns", async ({ page }) => {
    await navigateToTenants(page);
    const main = page.locator("main");
    await expect(main.locator("td").filter({ hasText: "default" }).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(main.locator("td").filter({ hasText: "Default Tenant" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("clicking tenant row opens the quotas tab", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    await expect(sheet.getByLabel("Databases", { exact: true })).toBeVisible();
    await expect(sheet.getByLabel("Users", { exact: true })).toBeVisible();
    await expect(sheet.getByLabel("Roles", { exact: true })).toBeVisible();
    await expect(sheet.getByTestId("save-quotas-btn")).toBeVisible();
  });

  test("quotas tab shows all quota field groups", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    for (const group of ["Storage", "Access", "Data"]) {
      await expect(sheet.getByRole("heading", { name: group, exact: true })).toBeVisible();
    }
    for (const id of [
      "quota-max-databases",
      "quota-max-raft-groups",
      "quota-max-storage-bytes",
      "quota-max-dedicated-wal-groups",
      "quota-max-certificates",
      "quota-max-collections",
      "quota-max-keys",
      "quota-max-backups",
    ]) {
      await expect(sheet.getByTestId(id)).toBeVisible();
    }
  });

  test("saving quotas updates tenant and shows success toast", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    await sheet.getByTestId("quota-max-databases").fill("10");
    await sheet.getByTestId("save-quotas-btn").click();
    await expect(page.getByText("Quotas saved for tenant default.")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("saving quotas persists max_dedicated_wal_groups to mock state", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    await sheet.getByTestId("quota-max-dedicated-wal-groups").fill("7");
    await sheet.getByTestId("save-quotas-btn").click();
    await expect(page.getByText("Quotas saved for tenant default.")).toBeVisible({ timeout: LOAD_TIMEOUT });

    // The mock state holds the snake_case key the SDK sends
    // (deepCamelToSnake: maxDedicatedWalGroups -> max_dedicated_wal_groups).
    const savedQuotas = await page.evaluate(() => {
      const w = window as unknown as Record<string, unknown>;
      const state = w.__QRDB_MOCK_STATE__ as {
        tenants: Array<{ id: string; quotas: Record<string, unknown> | null }>;
      };
      return state.tenants.find((t) => t.id === "default")?.quotas ?? null;
    });
    expect(savedQuotas).not.toBeNull();
    expect(savedQuotas?.max_dedicated_wal_groups).toBe(7);
  });

  test("tenant shows Custom after quotas are saved", async ({ page }) => {
    await openQuotaEditor(page);
    const sheet = page.getByTestId("tenant-sheet");
    await sheet.getByTestId("quota-max-databases").fill("5");
    await sheet.getByTestId("save-quotas-btn").click();
    await expect(page.getByText("Quotas saved for tenant default.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("tenant-sheet-close").click();
    await expect(sheet).toBeHidden();
    await expect(defaultQuotasCell(page)).toHaveText("Custom", { timeout: LOAD_TIMEOUT });
  });
});
