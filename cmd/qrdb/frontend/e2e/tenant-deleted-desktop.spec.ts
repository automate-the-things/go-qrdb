// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The desktop app lists the deleted tenants and reconciles them over its
 * tenant binding (TenantBinding.ListDeleted / ReconcileDeleted).
 */

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

test.describe("Admin - deleted tenants (desktop)", () => {
  test.use({
    mockState: {
      ...secondLaunchEmbeddedState,
      deletedTenants: [{ id: "acme", name: "Acme", isolation_type: "volume", deleted_at: "2026-11-30T10:00:00Z" }],
      reconcileDeletedReport: {
        inspected: 1,
        reclaimed: [{ tenant_id: "acme", op: "remove-dir", path: "/mock/data/acme" }],
        skipped: [],
        failed: [],
      },
    },
  });

  test("lists the deleted tenants and reconciles them", async ({ page }) => {
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.locator("aside").getByText("Tenants").click();
    const section = page.getByTestId("deleted-tenants");
    const table = section.getByTestId("deleted-tenants-table");
    await expect(table.getByText("acme", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("Acme", { exact: true })).toBeVisible();
    await expect(table.getByText("volume", { exact: true })).toBeVisible();

    await section.getByTestId("deleted-tenants-reconcile").click();
    const dialog = page.getByTestId("deleted-tenants-reconcile-confirm");
    await dialog.getByRole("button", { name: "Reconcile" }).click();
    await expect(section.getByTestId("deleted-tenants-report")).toContainText("Inspected 1; reclaimed 1; skipped 0; failed 0.", {
      timeout: LOAD_TIMEOUT,
    });
  });
});
