/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Tenants page lifecycle over REST (web mode, #1891): what the REST wire
 * alone can carry.
 *
 *   - 503 on GET /v1/tenants/deleted/list is the sealed window (SEALED,
 *     SEAL_STATE_UNCONFIRMED), not an absent tenant service: the page says
 *     the list is unavailable, never that no tenant was deleted, and Show
 *     more keeps its continuation token for a retry.
 *   - 404 or 501 on that list is a server without the tenant service: the
 *     list is empty and Reconcile is not offered (#2037).
 *   - A legacy tenant whose stored status is empty arrives as status "": the
 *     page shows it has no status and offers the repair moves pkg/tenant
 *     allows, Activate among them.
 */

import type { Page, Route } from "@playwright/test";
import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

const sealed = { error: "barrier sealed", code: "SEALED" };

function tombstone(i: number): Record<string, string> {
  return { id: `gone-${String(i).padStart(3, "0")}`, name: `Gone ${i}`, deleted_at: "2026-02-01T00:00:00Z" };
}

/** The one tenant, with a stored status the test sets. */
interface TenantState {
  status: string;
}

async function installTenantRoutes(page: Page, tenant: TenantState): Promise<void> {
  const record = (): Record<string, unknown> => ({
    id: "default",
    name: "Default Tenant",
    isolation_type: "barrier",
    status: tenant.status,
    createdAt: "2026-01-01T00:00:00Z",
    updatedAt: "2026-01-01T00:00:00Z",
  });
  await page.route("**/v1/tenants/list", (route) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [record()], total: 1 }) }),
  );
  await page.route("**/v1/tenants/default", (route: Route) => {
    if (route.request().method() === "PUT") {
      const body = route.request().postDataJSON() as { status?: string };
      if (body.status !== undefined) tenant.status = body.status;
    }
    return route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(record()) });
  });
}

/** Answers the deleted-tenant list from `answer`, called with the request's page token. */
async function routeDeleted(page: Page, answer: (token: string) => { status: number; body: unknown }): Promise<void> {
  await page.route("**/v1/tenants/deleted/list**", (route) => {
    const token = new URL(route.request().url()).searchParams.get("page_token") ?? "";
    const a = answer(token);
    return route.fulfill({ status: a.status, contentType: "application/json", body: JSON.stringify(a.body) });
  });
}

async function openTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-lifecycle")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Tenants page over REST - deleted tenants while sealed", () => {
  test("a 503 says the list is unavailable, not that none were deleted", async ({ page }) => {
    let isSealed = true;
    await installTenantRoutes(page, { status: "active" });
    await routeDeleted(page, () =>
      isSealed ? { status: 503, body: sealed } : { status: 200, body: { tombstones: [tombstone(0)] } },
    );
    await openTenants(page);

    const section = page.getByTestId("deleted-tenants");
    const err = page.getByTestId("deleted-tenants-error");
    await expect(err).toContainText("Deleted tenants are unavailable", { timeout: LOAD_TIMEOUT });
    await expect(err).toContainText("select Refresh");
    await expect(section).not.toContainText("No tenants have been deleted.");

    isSealed = false;
    await page.getByTestId("deleted-tenants-refresh").click();
    await expect(page.getByTestId("deleted-tenants-table").getByText("gone-000", { exact: true })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(err).toHaveCount(0);
  });

  test("a 503 on Show more keeps the shown page and the continuation", async ({ page }) => {
    let isSealed = false;
    await installTenantRoutes(page, { status: "active" });
    await routeDeleted(page, (token) => {
      if (token === "") return { status: 200, body: { tombstones: [tombstone(0)], next_page_token: "1" } };
      return isSealed ? { status: 503, body: sealed } : { status: 200, body: { tombstones: [tombstone(1)] } };
    });
    await openTenants(page);

    const table = page.getByTestId("deleted-tenants-table");
    await expect(table.getByText("gone-000", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    isSealed = true;
    await page.getByTestId("deleted-tenants-more").click();
    await expect(page.getByTestId("deleted-tenants-error")).toContainText("select Show more", { timeout: LOAD_TIMEOUT });
    await expect(table.getByText("gone-000", { exact: true })).toBeVisible();
    await expect(page.getByTestId("deleted-tenants-more")).toBeVisible();

    isSealed = false;
    await page.getByTestId("deleted-tenants-more").click();
    await expect(table.getByText("gone-001", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("deleted-tenants-more")).toHaveCount(0);
    await expect(page.getByTestId("deleted-tenants-error")).toHaveCount(0);
  });
});

test.describe("Tenants page over REST - deleted tenants without a tenant service", () => {
  for (const status of [404, 501]) {
    test(`a ${status} hides Reconcile until the list answers`, async ({ page }) => {
      let hasService = false;
      await installTenantRoutes(page, { status: "active" });
      await routeDeleted(page, () =>
        hasService
          ? { status: 200, body: { tombstones: [tombstone(0)] } }
          : { status, body: { error: "tenant service not available" } },
      );
      await openTenants(page);

      const section = page.getByTestId("deleted-tenants");
      await expect(section).toContainText("No tenants have been deleted.", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("deleted-tenants-refresh")).toBeVisible();
      await expect(page.getByTestId("deleted-tenants-reconcile")).toHaveCount(0);

      hasService = true;
      await page.getByTestId("deleted-tenants-refresh").click();
      await expect(page.getByTestId("deleted-tenants-table").getByText("gone-000", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("deleted-tenants-reconcile")).toBeVisible();
    });
  }
});

test.describe("Tenants page over REST - tenant with an empty status", () => {
  test("shows no status, offers every repair move and activates", async ({ page }) => {
    const tenant = { status: "" };
    await installTenantRoutes(page, tenant);
    await routeDeleted(page, () => ({ status: 200, body: { tombstones: [] } }));
    await openTenants(page);

    await expect(page.getByTestId("tenant-status-default")).toContainText("No status", { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-status-active-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-suspended-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-disabled-default")).toBeVisible();

    await page.getByTestId("tenant-status-active-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveText('Tenant "default" activated', { timeout: LOAD_TIMEOUT });
    expect(tenant.status).toBe("active");
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
    await expect(page.getByTestId("tenant-status-active-default")).toHaveCount(0);
  });

  test("an unknown stored status is shown as no status, never as active", async ({ page }) => {
    await installTenantRoutes(page, { status: "deleted" });
    await routeDeleted(page, () => ({ status: 200, body: { tombstones: [] } }));
    await openTenants(page);

    await expect(page.getByTestId("tenant-status-default")).toContainText("No status", { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-status-active-default")).toBeVisible();
  });
});
