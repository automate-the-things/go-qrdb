// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The deleted-tenants section of the tenants page (web mode): it lists the
 * retired ids from GET /v1/tenants/deleted/list, pages with the token, and
 * reconcile POSTs /v1/tenants/deleted/reconcile after a confirm and shows
 * the report.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

async function openTenants(page: Page): Promise<void> {
  await page.route("**/v1/tenants/list", (route) => {
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [], total: 0 }) });
  });
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Dashboard")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Web mode - deleted tenants", () => {
  test("lists the retired ids a page at a time", async ({ page }) => {
    await page.route("**/v1/tenants/deleted/list*", (route) => {
      const token = new URL(route.request().url()).searchParams.get("page_token");
      const body =
        token === "p2"
          ? { tombstones: [{ id: "gamma", name: "Gamma", deleted_at: "2026-11-03T00:00:00Z" }] }
          : {
              tombstones: [{ id: "acme", name: "Acme", isolation_type: "prefix", deleted_at: "2026-11-01T00:00:00Z" }],
              next_page_token: "p2",
            };
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
    });
    await openTenants(page);

    const section = page.getByTestId("deleted-tenants");
    await expect(section.getByTestId("deleted-tenants-table").getByText("acme", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await section.getByTestId("deleted-tenants-more").click();
    await expect(section.getByTestId("deleted-tenants-table").getByText("gamma", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(section.getByTestId("deleted-tenants-more")).toHaveCount(0);
  });

  test("reconcile asks first, then shows the report", async ({ page }) => {
    await page.route("**/v1/tenants/deleted/list*", (route) => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tombstones: [] }) });
    });
    let reconciled = 0;
    await page.route("**/v1/tenants/deleted/reconcile", (route) => {
      reconciled += 1;
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          inspected: 2,
          reclaimed: [{ tenant_id: "acme", path: "/data/acme" }],
          failed: [{ tenant_id: "beta", op: "remove", path: "/data/beta", error: "device busy" }],
        }),
      });
    });
    await openTenants(page);

    const section = page.getByTestId("deleted-tenants");
    await expect(section.getByText("No deleted tenants.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await section.getByTestId("deleted-tenants-reconcile").click();
    const dialog = page.getByTestId("deleted-tenants-reconcile-confirm");
    await expect(dialog).toBeVisible();
    expect(reconciled).toBe(0);
    await dialog.getByRole("button", { name: "Reconcile" }).click();

    const report = section.getByTestId("deleted-tenants-report");
    await expect(report).toContainText("Inspected 2; reclaimed 1; skipped 0; failed 1.", { timeout: LOAD_TIMEOUT });
    await expect(report).toContainText("device busy");
    expect(reconciled).toBe(1);
  });

  test("a failing list shows its error in the section", async ({ page }) => {
    await page.route("**/v1/tenants/deleted/list*", (route) => {
      void route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ error: "store unavailable" }) });
    });
    await openTenants(page);
    await expect(page.getByTestId("deleted-tenants-error")).toContainText("store unavailable", { timeout: LOAD_TIMEOUT });
  });
});
