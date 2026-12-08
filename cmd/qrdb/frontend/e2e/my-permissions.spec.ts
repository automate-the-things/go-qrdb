/**
 * My permissions page (#1894): the caller's own effective permissions, each
 * with its tenancy scope, on the desktop (RoleBinding.ListOwnPermissions,
 * mocked) and in the browser (GET /permissions/own, routed).
 */
import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import { webTest } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

/** Waits for the app shell, then opens My permissions from the rail. */
async function openMyPermissions(page: Page, beforeClick?: () => Promise<void>): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  if (beforeClick !== undefined) await beforeClick();
  await page.locator("aside").getByText("My permissions").click();
  await expect(page.getByTestId("my-permissions-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("My permissions (desktop)", () => {
  test.describe("with grants", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        ownPermissions: [
          { name: "kv:get", resource: "kv", action: "get", scope: "self" },
          {
            name: "permissions:resolve",
            resource: "permissions",
            action: "resolve",
            scope: "tenant-only",
          },
          { name: "tenants:list", resource: "tenants", action: "list", scope: "cross" },
          { name: "secrets:read", resource: "secrets", action: "read", scope: "self-strict" },
        ],
      },
    });

    test("lists each permission with its scope", async ({ page }) => {
      await openMyPermissions(page);

      const table = page.getByTestId("my-permissions-table");
      await expect(table).toBeVisible();
      await expect(table.getByText("kv:get")).toBeVisible();
      await expect(table.getByText("permissions:resolve")).toBeVisible();
      await expect(table.getByText("tenants:list")).toBeVisible();
      await expect(table.getByText("secrets:read")).toBeVisible();
      await expect(table.getByText("Own tenant (strict)", { exact: true })).toBeVisible();
      await expect(table.getByText("All tenants", { exact: true })).toBeVisible();
      // self-strict confines a grant to the caller's tenant, not to records
      // the caller owns: the label names the tenant, never "records".
      await expect(table.getByText("Own tenant only", { exact: true })).toBeVisible();
      await expect(table.getByText(/records/i)).toHaveCount(0);
      await expect(page.getByTestId("my-permissions-scope")).toHaveCount(4);
    });

    test("shows the binding error, then recovers on refresh", async ({ page }) => {
      await openMyPermissions(page, () =>
        injectError(page, "RoleBinding.ListOwnPermissions", "no RBAC client available"),
      );

      const alert = page.getByTestId("my-permissions-error");
      await expect(alert).toBeVisible();
      await expect(alert).toContainText("no RBAC client available");
      await expect(page.getByTestId("my-permissions-table")).toHaveCount(0);

      await clearError(page, "RoleBinding.ListOwnPermissions");
      await page.getByTestId("my-permissions-refresh").click();
      await expect(page.getByTestId("my-permissions-error")).toHaveCount(0);
      await expect(page.getByTestId("my-permissions-table").getByText("kv:get")).toBeVisible();
    });
  });

  test.describe("without grants", () => {
    test.use({ mockState: { ...secondLaunchEmbeddedState, ownPermissions: [] } });

    test("shows the empty state", async ({ page }) => {
      await openMyPermissions(page);

      await expect(page.getByTestId("my-permissions-empty")).toBeVisible();
      await expect(page.getByTestId("my-permissions-table")).toHaveCount(0);
    });
  });
});

webTest.describe("My permissions (web mode)", () => {
  webTest("reads GET /permissions/own and lists the caller's grants", async ({ page }) => {
    let calls = 0;
    await page.route("**/permissions/own", (route) => {
      calls += 1;
      return route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          permissions: [{ name: "kv:get", resource: "kv", action: "get", scope: "self" }],
        }),
      });
    });

    await openMyPermissions(page);

    const table = page.getByTestId("my-permissions-table");
    await expect(table.getByText("kv:get")).toBeVisible();
    await expect(table.getByText("Own tenant", { exact: true })).toBeVisible();
    expect(calls).toBeGreaterThan(0);
  });

  webTest("shows the server's error text", async ({ page }) => {
    await page.route("**/permissions/own", (route) =>
      route.fulfill({
        status: 401,
        contentType: "application/json",
        body: JSON.stringify({ error: "authentication required" }),
      }),
    );

    await openMyPermissions(page);

    await expect(page.getByTestId("my-permissions-error")).toContainText("authentication required");
  });
});
