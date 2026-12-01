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
} from "./fixtures/wails-mock.ts";
import { webTest } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Opens the roles page from the sidebar. */
async function navigateToRoles(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Roles").click();
  await expect(page.getByRole("heading", { name: "Roles", level: 1 })).toBeVisible();
}

/** Reloads the role list by leaving the page and coming back. */
async function reloadRoles(page: Page): Promise<void> {
  await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
  await page.locator("aside").getByText("Roles").click();
}

/** Seeds a role via the mock binding and returns the created role ID. */
async function seedRole(
  page: Page,
  name: string,
  permissions: string[] = [],
  tenant: string = "default",
): Promise<string> {
  return page.evaluate(
    ({ n, p, t }: { n: string; p: string[]; t: string }) => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          RoleBinding: {
            Create: (req: { name: string; tenant?: string; permissions?: string[] }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.RoleBinding.Create({ name: n, permissions: p, tenant: t }).then((r) => r.id);
    },
    { n: name, p: permissions, t: tenant },
  );
}

/** The table row of the named role. */
function roleRow(page: Page, name: string) {
  return page.getByTestId("roles-table-row").filter({ hasText: name });
}

/** Seeds a role, reloads the list and opens the role's sheet. */
async function openRole(page: Page, name: string, permissions: string[] = []): Promise<string> {
  const id = await seedRole(page, name, permissions);
  await reloadRoles(page);
  await roleRow(page, name).click();
  await expect(page.getByTestId("role-name")).toHaveValue(name, { timeout: LOAD_TIMEOUT });
  return id;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Role Management", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test.describe("Role list", () => {
    test("an empty list offers to create a role", async ({ page }) => {
      await navigateToRoles(page);
      const empty = page.getByTestId("roles-empty");
      await expect(empty).toContainText("No roles yet");
      await empty.getByRole("button", { name: "Create role" }).click();
      await expect(page).toHaveURL(/#\/access\/roles\?sheet=new$/);
      await expect(page.getByTestId("role-sheet")).toBeVisible();
    });

    test("lists roles with their permission count and type", async ({ page }) => {
      await navigateToRoles(page);
      await seedRole(page, "admin", ["*"]);
      await seedRole(page, "editor", ["kv:read", "kv:write", "kv:delete"]);
      await reloadRoles(page);

      await expect(page.getByTestId("roles-table-row")).toHaveCount(2, { timeout: LOAD_TIMEOUT });
      const editor = roleRow(page, "editor");
      await expect(editor).toContainText("3");
      await expect(editor).toContainText("Custom");
    });
  });

  test.describe("Create role", () => {
    test("creates a role from the sheet and lists it", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await expect(page).toHaveURL(/\?sheet=new$/);
      await page.getByTestId("role-name").fill("operator");
      await page.getByTestId("role-permission-extra").fill("kv:read:db/orders");
      await page.getByTestId("role-permission-add").click();
      await expect(page.getByTestId("role-scoped")).toContainText("kv:read:db/orders");
      await page.getByTestId("role-save").click();

      await expect(page.getByRole("alert").filter({ hasText: "Created role operator" })).toBeVisible();
      await expect(page.getByTestId("role-sheet")).toBeHidden();
      await expect(roleRow(page, "operator")).toContainText("1", { timeout: LOAD_TIMEOUT });
    });

    test("an empty name says what to enter", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await page.getByTestId("role-save").click();
      await expect(page.getByTestId("role-sheet").getByText("Enter a role name.")).toBeVisible();
    });

    test("a malformed scoped permission says how to write it", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await page.getByTestId("role-permission-extra").fill("not a permission");
      await page.getByTestId("role-permission-add").click();
      await expect(page.getByText("Write it as resource:action")).toBeVisible();
    });

    test("cancel closes the sheet without creating", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await page.getByTestId("role-name").fill("never");
      await page.getByTestId("role-cancel").click();
      await expect(page).toHaveURL(/#\/access\/roles$/);
      await expect(page.getByTestId("roles-empty")).toBeVisible();
    });

    test("the tenant defaults to 'default'", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await expect(page.getByTestId("role-tenant")).toHaveValue("default", { timeout: LOAD_TIMEOUT });
    });
  });

  test.describe("Create role without a default tenant", () => {
    // A fresh daemon lists only the System tenant; there is no "default".
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [{ id: "system", name: "System", created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-01T00:00:00Z" }],
      },
    });

    test("the tenant defaults to the first tenant the server lists", async ({ page }) => {
      await navigateToRoles(page);
      await page.getByTestId("roles-create").click();
      await expect(page.getByTestId("role-tenant")).toHaveValue("system", { timeout: LOAD_TIMEOUT });
      await page.getByTestId("role-name").fill("ops");
      await page.getByTestId("role-save").click();
      await expect(roleRow(page, "ops")).toBeVisible({ timeout: LOAD_TIMEOUT });
    });
  });

  test.describe("Edit role", () => {
    test("selecting a row opens its sheet at a deep link", async ({ page }) => {
      await navigateToRoles(page);
      const id = await openRole(page, "auditor", ["audit:read"]);
      await expect(page).toHaveURL(new RegExp(`\\?sheet=${id}$`));
      await expect(page.getByTestId("role-permissions")).toContainText("audit:read");
      await expect(page.getByTestId("role-save")).toHaveText("Save");
    });

    test("saves a renamed role", async ({ page }) => {
      await navigateToRoles(page);
      await openRole(page, "old-name");
      await page.getByTestId("role-name").fill("new-name");
      await page.getByTestId("role-save").click();
      await expect(page.getByRole("alert").filter({ hasText: "Saved role new-name" })).toBeVisible();
      await expect(roleRow(page, "new-name")).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("removes a scoped permission", async ({ page }) => {
      await navigateToRoles(page);
      await openRole(page, "scoped-role", ["kv:read:db/a"]);
      await page.getByRole("button", { name: "Remove kv:read:db/a" }).click();
      await expect(page.getByTestId("role-scoped")).toHaveCount(0);
    });

    test("Escape closes the sheet", async ({ page }) => {
      await navigateToRoles(page);
      await openRole(page, "esc-role");
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("role-sheet")).toBeHidden();
      await expect(page).toHaveURL(/#\/access\/roles$/);
    });
  });

  test.describe("Delete role", () => {
    test("deletes a custom role after confirmation", async ({ page }) => {
      await navigateToRoles(page);
      await openRole(page, "doomed-role");
      await page.getByTestId("role-delete").click();
      await page.getByTestId("role-delete-confirm").getByRole("button", { name: "Delete role" }).click();
      await expect(page.getByTestId("roles-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("a refused delete keeps the sheet open", async ({ page }) => {
      await navigateToRoles(page);
      await openRole(page, "sticky-role");
      await injectError(page, "RoleBinding.Delete", "role still assigned");
      await page.getByTestId("role-delete").click();
      await page.getByTestId("role-delete-confirm").getByRole("button", { name: "Delete role" }).click();
      await expect(page.getByRole("alert").filter({ hasText: "role still assigned" })).toBeVisible();
      await expect(page.getByTestId("role-sheet")).toBeVisible();
      await clearError(page, "RoleBinding.Delete");
    });
  });

  test.describe("Error handling", () => {
    test("a failed list says why", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
      await injectError(page, "RoleBinding.List", "access denied");
      await page.locator("aside").getByText("Roles").click();
      await expect(page.getByRole("alert").filter({ hasText: "access denied" })).toBeVisible({ timeout: 5_000 });
    });

    test("a failed create keeps the form", async ({ page }) => {
      await navigateToRoles(page);
      await injectError(page, "RoleBinding.Create", "role name conflict");
      await page.getByTestId("roles-create").click();
      await page.getByTestId("role-name").fill("conflicting");
      await page.getByTestId("role-save").click();
      await expect(page.getByRole("alert").filter({ hasText: "role name conflict" })).toBeVisible({ timeout: 5_000 });
      await expect(page.getByTestId("role-name")).toHaveValue("conflicting");
      await clearError(page, "RoleBinding.Create");
    });

    test("recovers from a list error", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
      await injectError(page, "RoleBinding.List", "service unavailable");
      await page.locator("aside").getByText("Roles").click();
      await expect(page.getByRole("alert")).toBeVisible({ timeout: 5_000 });
      await clearError(page, "RoleBinding.List");
      await reloadRoles(page);
      await expect(page.getByTestId("roles-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    });
  });
});

webTest.describe("Admin - Role Management (web mode)", () => {
  webTest("role creation failure shows the server's error text", async ({ page }) => {
    await page.route("**/roles", async (route) => {
      if (route.request().method() === "POST") {
        await route.fulfill({
          status: 400,
          contentType: "application/json",
          body: JSON.stringify({ error: 'tenant "nope" not found' }),
        });
      } else {
        await route.fallback();
      }
    });
    await page.route("**/permissions", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ categories: [] }) }),
    );
    await page.route("**/roles/list**", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ roles: [], total: 0, hasMore: false }),
      }),
    );

    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.locator("aside").getByText("Roles").click();
    await page.getByTestId("roles-create").click();
    await page.getByTestId("role-name").fill("ops");
    await page.getByTestId("role-save").click();

    const alert = page.getByRole("alert").last();
    await expect(alert).toContainText('tenant "nope" not found', { timeout: LOAD_TIMEOUT });
    await expect(alert).not.toContainText("transport:");
  });
});
