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

/** Navigates to admin mode and clicks the Roles sidebar link. */
async function navigateToRoles(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Toggle to admin mode

  // Click Roles in sidebar
  await page.locator("aside").getByText("Roles").click();
  await expect(page.locator(".breadcrumbs").getByText("Roles")).toBeVisible();
}

/**
 * Seeds a role via the mock binding and returns the created role ID.
 */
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
            Create: (req: {
              name: string;
              tenant?: string;
              permissions?: string[];
            }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.RoleBinding.Create({
        name: n,
        permissions: p,
        tenant: t,
      }).then((r) => r.id);
    },
    { n: name, p: permissions, t: tenant },
  );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Role Management", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test.describe("Role list", () => {
    test("displays empty state when no roles exist", async ({ page }) => {
      await navigateToRoles(page);

      // CrudTable shows empty message
      await expect(page.getByText("No roles found.")).toBeVisible();

      // Badge should show count of 0
      await expect(page.locator(".badge-ghost").getByText("0")).toBeVisible();
    });

    test("displays roles in the table after creation", async ({ page }) => {
      await navigateToRoles(page);

      // Seed roles via mock binding
      await seedRole(page, "admin", ["*"]);
      await seedRole(page, "viewer", ["kv:read"]);

      // Refresh the list by navigating away and back
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      // Wait for roles to appear in the table
      await expect(page.getByText("admin", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByText("viewer", { exact: true })).toBeVisible();

      // Badge should show count of 2
      await expect(page.locator(".badge-ghost").getByText("2")).toBeVisible();
    });

    test("shows permissions count in the table", async ({ page }) => {
      await navigateToRoles(page);

      // Seed a role with 3 permissions
      await seedRole(page, "editor", ["kv:read", "kv:write", "kv:delete"]);

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      await expect(page.getByText("editor")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Should show "3" for permissions count
      await expect(page.getByText("3")).toBeVisible();
    });

    test("shows Create Role button in toolbar", async ({ page }) => {
      await navigateToRoles(page);

      await expect(
        page.getByRole("button", { name: "Create Role" }),
      ).toBeVisible();
    });

    test("shows Custom type for non-system roles", async ({ page }) => {
      await navigateToRoles(page);

      await seedRole(page, "custom-role", []);

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      await expect(page.getByText("custom-role")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Should show "Custom" type in the table
      await expect(page.getByText("Custom", { exact: true })).toBeVisible();
    });
  });

  test.describe("Create role", () => {
    test("opens create form when Create Role button is clicked", async ({
      page,
    }) => {
      await navigateToRoles(page);

      await page.getByRole("button", { name: "Create Role" }).click();

      // RoleDetail should show "Create Role" heading
      await expect(page.getByText("Create Role")).toBeVisible();

      // Back button should be visible
      await expect(
        page.getByRole("button", { name: /^Back$/ }),
      ).toBeVisible();

      // Name input should be present
      await expect(page.getByPlaceholder("Enter role name")).toBeVisible();
    });

    test("creates a new role and returns to role list", async ({ page }) => {
      await navigateToRoles(page);

      // Click create
      await page.getByRole("button", { name: "Create Role" }).click();

      // Fill the form
      await page.getByPlaceholder("Enter role name").fill("operator");

      // Submit
      await page.getByRole("button", { name: "Create" }).click();

      // Toast should confirm creation
      await expect(page.locator('[role="alert"]')).toBeVisible();

      // Should return to role list and show the new role in the table
      await expect(
        page.getByText("operator", { exact: true }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("shows validation when role name is empty", async ({ page }) => {
      await navigateToRoles(page);

      await page.getByRole("button", { name: "Create Role" }).click();

      // The Create button should be disabled when name is empty
      const createBtn = page.getByRole("button", { name: "Create" });
      await expect(createBtn).toBeDisabled();
    });

    test("cancel returns to role list without creating", async ({ page }) => {
      await navigateToRoles(page);

      await page.getByRole("button", { name: "Create Role" }).click();
      await expect(page.getByPlaceholder("Enter role name")).toBeVisible();

      // Click Cancel
      await page.getByRole("button", { name: "Cancel" }).click();

      // Should return to role list
      await expect(page.getByText("No roles found.")).toBeVisible();
    });

    test("tenant ID defaults to 'default' in create form", async ({
      page,
    }) => {
      await navigateToRoles(page);

      await page.getByRole("button", { name: "Create Role" }).click();

      // The tenant field is a TenantSelect dropdown preselected to "default".
      const tenantSelect = page.locator("select#role-detail-tenant");
      await expect(tenantSelect).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(tenantSelect).toHaveValue("default");
    });
  });

  test.describe("Create role without a default tenant", () => {
    // A fresh daemon lists only the System tenant; there is no "default".
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [{ id: "system", name: "System" }],
      },
    });

    test("tenant defaults to the first tenant the server lists", async ({
      page,
    }) => {
      await navigateToRoles(page);
      await page.getByRole("button", { name: "Create Role" }).click();

      const tenantSelect = page.locator("select#role-detail-tenant");
      await expect(tenantSelect).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(tenantSelect).toHaveValue("system");

      await page.getByPlaceholder("Enter role name").fill("ops");
      await page.getByRole("button", { name: "Create" }).click();
      await expect(page.getByText("ops", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });

  test.describe("Edit role", () => {
    test("clicking a role row opens the edit form", async ({ page }) => {
      await navigateToRoles(page);

      // Seed a role
      await seedRole(page, "auditor", ["audit:read"]);

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      // Wait for the role to appear
      await expect(page.getByText("auditor")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Click the row
      await page.getByText("auditor").click();

      // Should show the edit form, and the click copied nothing
      await expect(page.getByText("Edit Role")).toBeVisible();
      await expect(page.locator('[role="alert"]')).toHaveCount(0);

      // Name field should be populated
      const nameInput = page.getByPlaceholder("Enter role name");
      await expect(nameInput).toHaveValue("auditor");
    });

    test("a refused clipboard is an info toast and opens no row", async ({
      page,
    }) => {
      await page.addInitScript(() => {
        Object.defineProperty(navigator, "clipboard", {
          configurable: true,
          value: {
            writeText: () => Promise.reject(new Error("NotAllowedError")),
          },
        });
      });
      await navigateToRoles(page);
      await seedRole(page, "copied-role");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();
      const cell = page.getByRole("cell", { name: "copied-role" });
      await expect(cell).toBeVisible({ timeout: LOAD_TIMEOUT });

      await cell.hover();
      await cell.getByTestId("cell-copy").click();

      const alert = page.locator('[role="alert"]');
      await expect(alert).toContainText("Clipboard unavailable");
      await expect(alert).toHaveClass(/alert-info/);
      await expect(page.locator(".alert-error")).toHaveCount(0);
      await expect(page.getByText("Edit Role")).toHaveCount(0);
    });

    test("back button returns to role list from edit form", async ({
      page,
    }) => {
      await navigateToRoles(page);

      await seedRole(page, "mgr-role");

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();
      await expect(page.getByText("mgr-role")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Open edit
      await page.getByText("mgr-role").click();
      await expect(page.getByText("Edit Role")).toBeVisible();

      // Click Back
      await page.getByRole("button", { name: /^Back$/ }).click();

      // Should return to role list
      await expect(
        page.locator(".badge-ghost").getByText("1"),
      ).toBeVisible();
    });

    test("edit form shows Details and Permissions sections", async ({
      page,
    }) => {
      await navigateToRoles(page);

      await seedRole(page, "test-role", ["kv:read"]);

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      await expect(page.getByText("test-role")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Open edit
      await page.getByText("test-role").click();

      // Verify sections
      await expect(
        page.getByRole("heading", { name: "Details" }),
      ).toBeVisible();
      await expect(
        page.getByRole("heading", { name: "Permissions" }),
      ).toBeVisible();

      // Save button should show "Save" (not "Create")
      await expect(
        page.getByRole("button", { name: "Save" }),
      ).toBeVisible();
    });
  });

  test.describe("Delete role", () => {
    /** Re-fetches the role list and opens the named role's detail view. */
    async function openRole(page: Page, name: string): Promise<void> {
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();
      await expect(page.getByText(name, { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await page.getByText(name, { exact: true }).click();
      await expect(page.getByText("Edit Role")).toBeVisible();
    }

    test("deletes a custom role after confirmation", async ({ page }) => {
      await navigateToRoles(page);
      await seedRole(page, "doomed-role");
      await openRole(page, "doomed-role");

      const del = page.getByTestId("role-delete");
      await del.click();
      await expect(del).toHaveText("Confirm Delete");
      await del.click();
      await expect(page.getByText("No roles found.")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });

    test("shows an error toast when role deletion fails", async ({ page }) => {
      await navigateToRoles(page);
      await seedRole(page, "sticky-role");
      await openRole(page, "sticky-role");

      await injectError(page, "RoleBinding.Delete", "role still assigned");
      const del = page.getByTestId("role-delete");
      await del.click();
      await del.click();
      await expect(page.locator('[role="alert"]').last()).toContainText(
        "role still assigned",
      );
      await expect(page.getByText("Edit Role")).toBeVisible();
      await clearError(page, "RoleBinding.Delete");
    });
  });

  test.describe("Error handling", () => {
    test("displays error toast when role list fails to load", async ({
      page,
    }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Inject error for role listing
      await injectError(page, "RoleBinding.List", "access denied");

      // Navigate to admin > Roles
      await page.locator("aside").getByText("Roles").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText("access denied");
    });

    test("displays error toast when role creation fails", async ({
      page,
    }) => {
      await navigateToRoles(page);

      // Inject error for role creation
      await injectError(page, "RoleBinding.Create", "role name conflict");

      // Open create form
      await page.getByRole("button", { name: "Create Role" }).click();
      await page.getByPlaceholder("Enter role name").fill("conflicting");

      // Submit
      await page.getByRole("button", { name: "Create" }).click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText("role name conflict");

      // Clear the error
      await clearError(page, "RoleBinding.Create");
    });

    test("recovers from list error after clearing", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Inject error
      await injectError(page, "RoleBinding.List", "service unavailable");

      await page.locator("aside").getByText("Roles").click();

      // Error toast
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });

      // Clear the error
      await clearError(page, "RoleBinding.List");

      // Navigate away and back
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Roles").click();

      // Should show empty state
      await expect(page.getByText("No roles found.")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });
});

/** Every reconcile call the Wails mock received, in order. */
async function reconcileCalls(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const w = window as unknown as Record<string, unknown>;
    const state = w.__QRDB_MOCK_STATE__ as { roleReconcileCalls?: string[] };
    return [...(state.roleReconcileCalls ?? [])];
  });
}

// Built-in roles are immutable on main (requireCanonicalSystemRole refuses
// an update of a built-in role's permissions), so a live daemon never has a
// drifted built-in role. The "created" and "updated" rows of the report are
// therefore proven here, in the mocked desktop tier, over seeded reports.
test.describe("Reconcile built-in roles", () => {
  test.describe("a report with changes", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        roleReconcileReport: {
          tenant_id: "default",
          roles: [
            {
              role_id: "role-auditor",
              name: "auditor",
              created: true,
              added: ["audit:read", "audit:export"],
            },
            {
              role_id: "role-operator",
              name: "operator",
              created: false,
              added: ["kv:watch"],
              removed: ["kv:legacy"],
            },
          ],
        },
      },
    });

    test("confirm runs the reconcile and shows created and updated roles", async ({ page }) => {
      await navigateToRoles(page);

      await page.getByTestId("role-reconcile-tenant-btn").click();
      const dialog = page.getByTestId("role-reconcile-confirm");
      await expect(dialog).toBeVisible();
      await expect(dialog).toContainText("Converge the built-in roles of");
      await page.getByTestId("role-reconcile-confirm-confirm").click();

      const report = page.getByTestId("role-reconcile-report");
      await expect(report).toBeVisible({ timeout: LOAD_TIMEOUT });
      const created = report.locator('[data-role-id="role-auditor"]');
      await expect(created).toContainText("auditor");
      await expect(created).toContainText("created");
      await expect(created).toContainText("audit:read, audit:export");
      const updated = report.locator('[data-role-id="role-operator"]');
      await expect(updated).toContainText("updated");
      await expect(updated).toContainText("kv:watch");
      await expect(updated).toContainText("kv:legacy");
      await expect(report.getByTestId("role-reconcile-agree")).toHaveCount(0);
      expect(await reconcileCalls(page)).toHaveLength(1);
      expect((await reconcileCalls(page))[0]).toMatch(/^Reconcile:/);

      await page.getByTestId("role-reconcile-report-close").click();
      await expect(report).toHaveCount(0);
    });

    test("the role list is re-fetched after a success", async ({ page }) => {
      await navigateToRoles(page);
      await expect(page.getByText("No roles found.")).toBeVisible({ timeout: LOAD_TIMEOUT });

      // A role the server now holds but the page has not fetched yet.
      await seedRole(page, "auditor", ["audit:read", "audit:export"]);
      await expect(page.getByText("No roles found.")).toBeVisible();

      await page.getByTestId("role-reconcile-tenant-btn").click();
      await page.getByTestId("role-reconcile-confirm-confirm").click();
      await expect(page.getByTestId("role-reconcile-report")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByRole("cell", { name: "auditor", exact: true }).first()).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByText("No roles found.")).toHaveCount(0);
    });
  });

  test.describe("agreement and cancel", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("cancel calls nothing", async ({ page }) => {
      await navigateToRoles(page);

      await page.getByTestId("role-reconcile-all-btn").click();
      const dialog = page.getByTestId("role-reconcile-confirm");
      await expect(dialog).toContainText("every tenant");
      await page.getByTestId("role-reconcile-confirm-cancel").click();
      await expect(dialog).not.toBeVisible();

      expect(await reconcileCalls(page)).toEqual([]);
      await expect(page.getByTestId("role-reconcile-report")).toHaveCount(0);
    });

    test("an empty report reads as agreement, not an error", async ({ page }) => {
      await navigateToRoles(page);

      await page.getByTestId("role-reconcile-tenant-btn").click();
      await page.getByTestId("role-reconcile-confirm-confirm").click();

      const report = page.getByTestId("role-reconcile-report");
      await expect(report).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(report.getByTestId("role-reconcile-agree")).toHaveText(
        "Built-in roles already agree with this server",
      );
      await expect(report.getByTestId("role-reconcile-row")).toHaveCount(0);
      await expect(page.locator(".alert-error")).toHaveCount(0);
    });

    test("a refused pass shows the server's error and no report", async ({ page }) => {
      await navigateToRoles(page);
      await injectError(
        page,
        "RoleBinding.ReconcileAllTenants",
        "permission denied: roles:reconcile_all",
      );

      await page.getByTestId("role-reconcile-all-btn").click();
      await page.getByTestId("role-reconcile-confirm-confirm").click();

      const alert = page.locator('[role="alert"]').last();
      await expect(alert).toContainText("permission denied: roles:reconcile_all", {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("role-reconcile-report")).toHaveCount(0);
      expect(await reconcileCalls(page)).toEqual(["ReconcileAllTenants"]);
      await clearError(page, "RoleBinding.ReconcileAllTenants");
    });
  });

  test.describe("a partial pass", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        roleReconcileAllReport: {
          tenants: [
            { tenant_id: "system" },
            {
              tenant_id: "acme",
              roles: [{ role_id: "role-acme-admin", name: "admin", created: true, added: ["*"] }],
            },
          ],
          skipped: [{ tenant_id: "vault", reason: "sealed", detail: "tenant store sealed" }],
          failed: [{ tenant_id: "broken", error: "storage unavailable" }],
        },
      },
    });

    test("shows each tenant, the skipped and failed tenants and the partial-pass header", async ({
      page,
    }) => {
      await navigateToRoles(page);

      await page.getByTestId("role-reconcile-all-btn").click();
      await page.getByTestId("role-reconcile-confirm-confirm").click();

      const report = page.getByTestId("role-reconcile-report");
      await expect(report).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(report.getByTestId("role-reconcile-partial")).toHaveText(
        "Partial pass: 1 tenant failed",
      );
      await expect(
        report.locator('[data-testid="role-reconcile-tenant"][data-tenant-id="system"]'),
      ).toContainText("Built-in roles already agree with this server");
      await expect(
        report.locator('[data-testid="role-reconcile-tenant"][data-tenant-id="acme"]'),
      ).toContainText("created");
      const skipped = report.getByTestId("role-reconcile-skipped");
      await expect(skipped).toContainText("vault");
      await expect(skipped).toContainText("sealed");
      await expect(skipped).toContainText("tenant store sealed");
      const failed = report.getByTestId("role-reconcile-failed");
      await expect(failed).toContainText("broken");
      await expect(failed).toContainText("storage unavailable");
      expect(await reconcileCalls(page)).toEqual(["ReconcileAllTenants"]);
    });
  });
});

webTest.describe("Admin - Role Management (web mode)", () => {
  webTest(
    "role creation failure shows the server's error text",
    async ({ page }) => {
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
        route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ categories: [] }),
        }),
      );
      await page.route("**/roles/list**", (route) =>
        route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ roles: [], total: 0, hasMore: false }),
        }),
      );

      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
      await page.locator("aside").getByText("Roles").click();
      await page.getByRole("button", { name: "Create Role" }).click();
      await page.getByPlaceholder("Enter role name").fill("ops");
      await page.getByRole("button", { name: "Create" }).click();

      const alert = page.locator('[role="alert"]').last();
      await expect(alert).toContainText('tenant "nope" not found', {
        timeout: LOAD_TIMEOUT,
      });
      await expect(alert).not.toContainText("transport:");
    },
  );
});
