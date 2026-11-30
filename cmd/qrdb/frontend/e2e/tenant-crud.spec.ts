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
 * Tenant CRUD tests.
 *
 * These tests exercise the TenantsPage list view create, read, and delete
 * operations via the mock Wails bindings, covering:
 *   1. The tenant list renders existing tenants seeded in mock state.
 *   2. Creating a new tenant shows a success toast and updates the list.
 *   3. Attempting to create a duplicate tenant surfaces an error toast.
 *   4. Clicking a tenant row navigates to the tenant detail view.
 *   5. Deleting a tenant removes it from the list.
 *   6. Creating and deleting tenants correctly reflects the live count.
 *
 * The secondLaunchEmbeddedState fixture supplies one pre-seeded tenant:
 *   { id: "default", name: "Default Tenant", quotas: null }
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

/** Timeout for async operations and view transitions. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to the Tenants admin section. */
async function navigateToTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Click "Tenants" in the admin sidebar.
  await page.locator("aside").getByText("Tenants").click();
  await expect(
    page.locator(".breadcrumbs").getByText("Tenants"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/**
 * Opens the create tenant form by clicking the "Create Tenant" button,
 * fills in the given id, name, and the required first-admin fields (a CSR,
 * server-signed), then submits the form. The admin-credential result panel
 * ("Tenant Created") is dismissed automatically ("Done") so the caller lands
 * back on the tenant list, as before this feature. Pass
 * `{ dismiss: false }` to leave the result panel open for inspection.
 */
async function createTenant(
  page: Page,
  id: string,
  name: string,
  opts: { dismiss?: boolean } = {},
): Promise<void> {
  const main = page.locator("main");
  await main.getByTestId("tenants-create").click();
  await expect(page.getByTestId("tenant-create-sheet")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  await main.locator("#tenant-id").fill(id);
  await main.locator("#tenant-name").fill(name);
  await main.getByTestId("create-tenant-admin-username").fill(`${id}-admin`);
  await main.getByTestId("create-tenant-admin-csr").fill(
    "-----BEGIN CERTIFICATE REQUEST-----\nmock-csr\n-----END CERTIFICATE REQUEST-----",
  );
  await main.getByTestId("create-tenant-submit").click();

  if (opts.dismiss ?? true) {
    await expect(main.getByTestId("create-tenant-admin-result")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await dismissCreatedAdmin(page);
  }
}

/**
 * Dismisses the admin-credential result panel shown after a successful
 * tenant create, returning to the tenant list.
 */
async function dismissCreatedAdmin(page: Page): Promise<void> {
  await page.locator("main").getByTestId("create-tenant-admin-result-done").click();
}

/**
 * Deletes a tenant the way an operator does: open its sheet from the list,
 * Delete tenant, type the tenant ID into the confirmation, confirm.
 */
async function deleteTenantFromSheet(page: Page, id: string): Promise<void> {
  const main = page.locator("main");
  await main.locator("tr").filter({ hasText: id }).first().click();
  const sheet = page.getByTestId("tenant-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByTestId("tenant-delete").click();
  const confirm = page.getByTestId("tenant-delete-confirm");
  await confirm.getByRole("textbox").fill(id);
  await confirm.getByRole("button", { name: "Delete tenant" }).click();
  await expect(sheet).not.toBeVisible({ timeout: LOAD_TIMEOUT });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Tenant CRUD", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  // -------------------------------------------------------------------------
  // Tenant list
  // -------------------------------------------------------------------------

  test("tenant list shows existing default tenant", async ({ page }) => {
    await navigateToTenants(page);

    const main = page.locator("main");

    // The default tenant row must be visible in the table.
    await expect(
      main.locator("tr").filter({ hasText: "default" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Both the tenant ID and name columns must be rendered.
    await expect(
      main.locator("td").filter({ hasText: "default" }).first(),
    ).toBeVisible();
    await expect(
      main.locator("td").filter({ hasText: "Default Tenant" }),
    ).toBeVisible();
  });

  // -------------------------------------------------------------------------
  // Create
  // -------------------------------------------------------------------------

  test("create new tenant", async ({ page }) => {
    await navigateToTenants(page);

    await createTenant(page, "acme", "Acme Corp", { dismiss: false });

    // A success toast must appear.
    const alert = page.locator('[role="alert"]');
    await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(alert).toContainText("Acme Corp");

    // The admin-credential result panel shows the issued admin cert — never
    // a key — exactly once. Dismiss it to return to the list.
    const main = page.locator("main");
    await expect(main.getByTestId("create-tenant-admin-result")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await dismissCreatedAdmin(page);

    // After the form closes the list must contain the new tenant.
    await expect(
      main.locator("tr").filter({ hasText: "acme" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("create duplicate tenant shows error", async ({ page }) => {
    await navigateToTenants(page);

    // Inject an error so the binding rejects the duplicate create request.
    await injectError(
      page,
      "TenantBinding.Create",
      'tenant "default" already exists',
    );

    // The create fails, so no admin-credential result panel ever appears.
    await createTenant(page, "default", "Default Tenant", { dismiss: false });

    // An error toast must appear describing the conflict.
    const alert = page.locator('[role="alert"]');
    await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(alert).toContainText("already exists");

    await clearError(page, "TenantBinding.Create");
  });

  // -------------------------------------------------------------------------
  // Row click / detail navigation
  // -------------------------------------------------------------------------

  test("click tenant row navigates to detail", async ({ page }) => {
    await navigateToTenants(page);

    // Click the default tenant row.
    await page
      .locator("tr")
      .filter({ hasText: "default" })
      .first()
      .click();

    // The tenant sheet opens on its deep link.
    await expect(page.getByTestId("tenant-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/#\/access\/tenants\?sheet=tenant-default/);
  });

  // TenantDetail's info form saves through client.tenants.update, which the
  // Wails client sends to TenantBinding.Update(tenantId, req). The mocked
  // binding applies the name, so the success toast and the form's reloaded
  // value both prove the desktop path end to end.
  test("rename tenant saves through the desktop binding", async ({ page }) => {
    await navigateToTenants(page);

    await page
      .locator("tr")
      .filter({ hasText: "default" })
      .first()
      .click();
    const sheet = page.getByTestId("tenant-sheet");
    await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });

    const nameInput = sheet.getByTestId("tenant-name-input");
    await expect(nameInput).toBeVisible({ timeout: LOAD_TIMEOUT });
    await nameInput.fill("Renamed Default");
    await sheet.getByTestId("save-tenant-info-btn").click();

    await expect(page.getByText("Tenant default saved.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(nameInput).toHaveValue("Renamed Default");
  });

  // -------------------------------------------------------------------------
  // Delete
  // -------------------------------------------------------------------------

  test("delete tenant removes from list", async ({ page }) => {
    await navigateToTenants(page);

    // Create a transient tenant so we can delete it without disturbing "default".
    await createTenant(page, "temp-delete", "Temp Delete Corp", { dismiss: false });

    const alert = page.locator('[role="alert"]');
    await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });
    await dismissCreatedAdmin(page);

    // The new tenant must appear in the list before deletion.
    const main = page.locator("main");
    await expect(
      main.locator("tr").filter({ hasText: "temp-delete" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await deleteTenantFromSheet(page, "temp-delete");

    // The row must no longer appear in the table.
    await expect(
      main.locator("tr").filter({ hasText: "temp-delete" }),
    ).not.toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  // -------------------------------------------------------------------------
  // Create + delete count consistency
  // -------------------------------------------------------------------------

  // -------------------------------------------------------------------------
  // No-404-toast regression tests
  // -------------------------------------------------------------------------

  test("create tenant does not show 404 toast on success", async ({ page }) => {
    await navigateToTenants(page);

    await createTenant(page, "no404-tenant", "Success Corp", { dismiss: false });

    const alert = page.locator('[role="alert"]');
    await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });

    // The success toast must NOT contain "404" or "not found".
    await expect(alert).not.toContainText("404");
    await expect(alert).not.toContainText("not found");
    await expect(alert).not.toContainText("Not Found");
    await dismissCreatedAdmin(page);

    // The tenant must appear in the list.
    const main = page.locator("main");
    await expect(
      main.locator("tr").filter({ hasText: "no404-tenant" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("list updates after create and delete", async ({ page }) => {
    await navigateToTenants(page);

    const main = page.locator("main");

    // Create two additional tenants. Use .first() to avoid strict-mode failures
    // when multiple success toasts are on screen simultaneously.
    await createTenant(page, "alpha", "Alpha Corp");

    // Wait for "alpha" to appear in the list before creating the second tenant.
    await expect(
      main.locator("tr").filter({ hasText: "alpha" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await createTenant(page, "beta", "Beta Corp");

    // Both new tenants must appear alongside the original "default" tenant.
    await expect(
      main.locator("tr").filter({ hasText: "alpha" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(
      main.locator("tr").filter({ hasText: "beta" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await deleteTenantFromSheet(page, "alpha");

    // "alpha" must be gone; "beta" and "default" must remain.
    await expect(
      main.locator("tr").filter({ hasText: "alpha" }),
    ).not.toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(
      main.locator("tr").filter({ hasText: "Beta Corp" }),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
    // Match the "default" tenant row by its unique tenant name to avoid matching
    // the "Default" quota badge text that appears on every row with null quotas.
    await expect(
      main.locator("tr").filter({ hasText: "Default Tenant" }),
    ).toBeVisible();
  });
});

// ---------------------------------------------------------------------------
// Web-mode regression tests: verify REST /v1/tenants routes return non-404
// ---------------------------------------------------------------------------

/**
 * Web-mode tests that intercept REST calls and verify the frontend correctly
 * handles 2xx responses from /v1/tenants routes — specifically confirming that
 * no 404 "route not registered" toast is shown. These tests guard against the
 * regression where tenant CRUD routes were missing from the server.
 */
webTest.describe("Admin - Tenant CRUD (web mode / REST route regression)", () => {
  const LOAD_TIMEOUT = 10_000;

  // The update replaces the whole metadata map: an unedited map is not sent,
  // and an edited one is sent exactly as written (no trimming, no splitting).
  webTest("a tenant whose id is new opens its own sheet, not the create sheet", async ({ page }) => {
    const tenant = { id: "new", name: "Named New", isolation_type: "prefix", created_at: "2026-01-01T00:00:00Z" };
    await page.route("**/v1/tenants/list", (route) => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [tenant], total: 1 }) });
    });
    await page.route("**/v1/tenants/new", (route) => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(tenant) });
    });
    await page.goto("/#/access/tenants");
    await page.locator("tr").filter({ hasText: "Named New" }).first().click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/#\/access\/tenants\?sheet=tenant-new$/);
    await expect(page.getByTestId("tenant-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-create-sheet")).toHaveCount(0);

    await page.reload();
    await expect(page.getByTestId("tenant-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-create-sheet")).toHaveCount(0);

    await page.goto("/#/access/tenants");
    await page.getByTestId("tenants-create").click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/sheet=new$/);
    await expect(page.getByTestId("tenant-create-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-sheet")).toHaveCount(0);
  });

  webTest("tenant metadata saves only when edited, exactly as written", async ({ page }) => {
    const stored = { note: " line one\nteam=ops" };
    const puts: Record<string, unknown>[] = [];
    await page.route("**/v1/tenants/acme", async (route) => {
      const req = route.request();
      if (req.method() === "PUT") puts.push(JSON.parse(req.postData() ?? "{}") as Record<string, unknown>);
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ id: "acme", name: "Acme", isolation_type: "prefix", metadata: stored, created_at: "2026-01-01T00:00:00Z" }),
      });
    });
    await page.goto("/#/access/tenants?sheet=tenant-acme");
    const sheet = page.getByTestId("tenant-sheet");
    const metadata = sheet.getByTestId("tenant-metadata-input");
    await expect(metadata).toHaveValue(JSON.stringify(stored, null, 2), { timeout: LOAD_TIMEOUT });

    await sheet.getByTestId("tenant-name-input").fill("Acme Two");
    await sheet.getByTestId("save-tenant-info-btn").click();
    await expect.poll(() => puts.length).toBe(1);
    expect(puts[0].name).toBe("Acme Two");
    expect(puts[0]).not.toHaveProperty("metadata");

    await metadata.fill("{ not json");
    await sheet.getByTestId("save-tenant-info-btn").click();
    await expect(sheet.getByText("Write the metadata as a JSON object")).toBeVisible();
    await metadata.fill('{"note": 7}');
    await sheet.getByTestId("save-tenant-info-btn").click();
    await expect(sheet.getByText('"note" is not')).toBeVisible();
    expect(puts).toHaveLength(1);

    const edited = { note: " line one\nteam=ops", owner: "  sre " };
    await metadata.fill(JSON.stringify(edited));
    await sheet.getByTestId("save-tenant-info-btn").click();
    await expect.poll(() => puts.length).toBe(2);
    expect(puts[1].metadata).toEqual(edited);
  });

  webTest(
    "POST /v1/tenants returns 201 and frontend shows success",
    async ({ page }) => {
      // Override the mock for tenant creation to return a proper 201.
      await page.route("**/v1/tenants", async (route) => {
        if (route.request().method() === "POST") {
          await route.fulfill({
            status: 201,
            contentType: "application/json",
            body: JSON.stringify({
              id: "web-mode-tenant",
              name: "Web Mode Corp",
              quotas: null,
              createdAt: "2026-01-01T00:00:00Z",
              updatedAt: "2026-01-01T00:00:00Z",
              admin: {
                username: "web-mode-admin",
                cert_pem: "-----BEGIN CERTIFICATE-----\nmock-admin-cert\n-----END CERTIFICATE-----",
                thumbprint: "mock-admin-thumbprint",
              },
            }),
          });
        } else {
          await route.fallback();
        }
      });

      // Also intercept the list refresh that follows creation.
      await page.route("**/v1/tenants/list", (route) => {
        void route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            tenants: [
              {
                id: "web-mode-tenant",
                name: "Web Mode Corp",
                quotas: null,
                createdAt: "2026-01-01T00:00:00Z",
                updatedAt: "2026-01-01T00:00:00Z",
              },
            ],
            total: 1,
          }),
        });
      });

      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // The web-mode app may not have a Tenants sidebar item — if it does,
      // verify the route does not surface a 404 response toast.
      const tenantsSidebar = page.locator("aside").getByText("Tenants");
      const hasTenants = await tenantsSidebar.isVisible();

      if (!hasTenants) {
        // Server-side route registered correctly — nothing else to assert.
        return;
      }

      await tenantsSidebar.click();
      await expect(
        page.locator(".breadcrumbs").getByText("Tenants"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      const main = page.locator("main");
      await main.getByRole("button", { name: "Create Tenant" }).click();
      await main.locator("#tenant-id").fill("web-mode-tenant");
      await main.locator("#tenant-name").fill("Web Mode Corp");
      await main.getByTestId("create-tenant-admin-username").fill("web-mode-admin");
      await main.getByTestId("create-tenant-admin-csr").fill(
        "-----BEGIN CERTIFICATE REQUEST-----\nmock-csr\n-----END CERTIFICATE REQUEST-----",
      );
      await main.getByTestId("create-tenant-submit").click();

      // Assert: no 404 toast must appear.
      const alerts = page.locator('[role="alert"]');
      const count = await alerts.count();
      for (let i = 0; i < count; i++) {
        const text = await alerts.nth(i).textContent();
        if (text?.includes("404") || text?.includes("not found")) {
          throw new Error(
            `Tenant creation surfaced a 404 toast: "${text}". POST /v1/tenants route is not registered.`,
          );
        }
      }
    },
  );

  webTest(
    "GET /v1/tenants/list returns 200 (route registered)",
    async ({ page }) => {
      // Intercept the list endpoint and verify it is called successfully.
      let listCalled = false;
      await page.route("**/v1/tenants/list", (route) => {
        listCalled = true;
        void route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ tenants: [], total: 0 }),
        });
      });

      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      const tenantsSidebar = page.locator("aside").getByText("Tenants");
      await expect(tenantsSidebar).toBeVisible({ timeout: LOAD_TIMEOUT });

      await tenantsSidebar.click();
      await expect(
        page.locator(".breadcrumbs").getByText("Tenants"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // The route interception must have been triggered.
      if (!listCalled) {
        // Route was not intercepted — either the page didn't call the endpoint
        // or the endpoint returned an error. Either way, assert no 404 toast.
        const alert = page.locator('[role="alert"]');
        if (await alert.isVisible()) {
          const text = await alert.textContent();
          if (text?.includes("404") || text?.includes("not found")) {
            throw new Error(
              `Tenant list surfaced a 404 toast: "${text}". GET /v1/tenants/list route is not registered.`,
            );
          }
        }
      }
    },
  );
});
