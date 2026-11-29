// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Reconcile built-in roles on the roles page (web mode): the header action
 * asks first, POSTs /roles/reconcile with the tenant in the filter, shows
 * the report and re-reads the roles.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

async function openRoles(page: Page): Promise<{ lists: () => number }> {
  let lists = 0;
  await page.route("**/v1/tenants/list", (route) => {
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [], total: 0 }) });
  });
  await page.route("**/roles/list**", (route) => {
    lists += 1;
    void route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({ roles: [{ id: "r1", name: "admin", tenant_id: "default", permissions: ["kv:read"], system: true }] }),
    });
  });
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Dashboard")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Roles", { exact: true }).click();
  await expect(page.getByTestId("roles-table").getByText("admin", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  return { lists: () => lists };
}

test.describe("Web mode - reconcile built-in roles", () => {
  test("asks first, then shows the report and re-reads the roles", async ({ page }) => {
    const bodies: string[] = [];
    await page.route("**/roles/reconcile", (route) => {
      bodies.push(route.request().postData() ?? "");
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          tenant_id: "default",
          roles: [
            { role_id: "r1", name: "admin", created: false, added: ["kv:write"], removed: [] },
            { role_id: "r2", name: "reader", created: true },
            { role_id: "r3", name: "auditor", created: false },
          ],
        }),
      });
    });
    const roles = await openRoles(page);
    const before = roles.lists();

    await page.getByTestId("roles-reconcile").click();
    const dialog = page.getByTestId("roles-reconcile-confirm");
    await expect(dialog).toBeVisible();
    expect(bodies).toHaveLength(0);
    await dialog.getByRole("button", { name: "Reconcile" }).click();

    const report = page.getByTestId("roles-reconcile-report");
    await expect(report).toContainText("admin: 1 added, 0 removed", { timeout: LOAD_TIMEOUT });
    await expect(report).toContainText("reader: created");
    await expect(report).toContainText("auditor: unchanged");
    expect(bodies).toHaveLength(1);
    await expect.poll(() => roles.lists()).toBeGreaterThan(before);
  });

  test("a refused reconcile keeps the dialog and shows the error", async ({ page }) => {
    await page.route("**/roles/reconcile", (route) => {
      void route.fulfill({ status: 403, contentType: "application/json", body: JSON.stringify({ error: "security officer only" }) });
    });
    await openRoles(page);
    await page.getByTestId("roles-reconcile").click();
    await page.getByTestId("roles-reconcile-confirm").getByRole("button", { name: "Reconcile" }).click();
    await expect(page.getByText("security officer only").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("roles-reconcile-report")).toHaveCount(0);
  });
});
