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
 * Tenant lifecycle on the Tenants page (desktop bindings, #1891):
 *   - status moves (TenantBinding.Update with a status), only the moves
 *     pkg/tenant allows, each confirmed first and its outcome stated;
 *   - Seal barrier (TenantBinding.BarrierSeal), confirmed first;
 *   - the deleted-tenants list a page at a time (TenantBinding.ListDeleted);
 *   - Reconcile (TenantBinding.ReconcileDeleted), confirmed first, with its
 *     report of what it removed, skipped and could not remove.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { MockDeletedTenant, MockState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations and view transitions. */
const LOAD_TIMEOUT = 10_000;

function tombstone(i: number): MockDeletedTenant {
  return {
    id: `gone-${String(i).padStart(3, "0")}`,
    name: `Gone ${i}`,
    isolation_type: "barrier",
    deleted_at: "2026-02-01T00:00:00Z",
  };
}

function lifecycleState(extra: Partial<MockState> = {}): MockState {
  return {
    ...secondLaunchEmbeddedState,
    tenants: [
      {
        id: "default",
        name: "Default Tenant",
        quotas: null,
        status: "active",
        created_at: "2026-01-01T00:00:00Z",
        updated_at: "2026-01-01T00:00:00Z",
      },
    ],
    tenantBarriers: {
      default: { sealed: false, initialized: true, strategy: "passphrase", passphrase: "tenant-pass" },
    },
    ...extra,
  };
}

async function openTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-lifecycle")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Admin - Tenant status and seal", () => {
  test.use({ mockState: lifecycleState() });

  test("shows the status and only the allowed moves", async ({ page }) => {
    await openTenants(page);
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
    await expect(page.getByTestId("tenant-status-suspended-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-disabled-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-active-default")).toHaveCount(0);
    await expect(page.getByTestId("tenant-seal-btn-default")).toBeVisible();
  });

  test("suspend asks first, states the outcome and re-reads the status", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("tenant-status-suspended-default").click();
    const dialog = page.getByTestId("tenant-lifecycle-confirm");
    await expect(dialog).toBeVisible();
    await expect(dialog).toContainText("Suspend tenant default");
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();

    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveText('Tenant "default" suspended', { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-status-default")).toContainText("Suspended");
    await expect(page.getByTestId("tenant-status-active-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-suspended-default")).toHaveCount(0);

    await page.getByTestId("tenant-status-active-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveText('Tenant "default" activated', { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
  });

  test("cancel leaves the tenant as it was", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("tenant-status-disabled-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-cancel").click();
    await expect(page.getByTestId("tenant-lifecycle-confirm")).not.toBeVisible();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveCount(0);
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
  });

  test("a refused status move says what failed and how to fix it", async ({ page }) => {
    await openTenants(page);
    await injectError(page, "TenantBinding.Update", "permission denied");
    await page.getByTestId("tenant-status-disabled-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();

    const outcome = page.getByTestId("tenant-lifecycle-outcome");
    await expect(outcome).toHaveAttribute("role", "alert", { timeout: LOAD_TIMEOUT });
    await expect(outcome).toContainText('Could not disable for tenant "default"');
    await expect(outcome).toContainText("permission denied");
    await expect(outcome).toContainText("Check that you may set tenant status");
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
    await clearError(page, "TenantBinding.Update");
  });

  test("seal barrier asks first and states the outcome", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("tenant-seal-btn-default").click();
    await expect(page.getByTestId("tenant-lifecycle-confirm")).toContainText("cannot be read until its barrier is unsealed");
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveText('Tenant "default" barrier sealed', { timeout: LOAD_TIMEOUT });
  });

  test("a refused seal says what failed and how to fix it", async ({ page }) => {
    await openTenants(page);
    await injectError(page, "TenantBinding.BarrierSeal", "barrier not initialized");
    await page.getByTestId("tenant-seal-btn-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    const outcome = page.getByTestId("tenant-lifecycle-outcome");
    await expect(outcome).toHaveAttribute("role", "alert", { timeout: LOAD_TIMEOUT });
    await expect(outcome).toContainText("barrier not initialized");
    await expect(outcome).toContainText("initialize it under Barrier management");
    await clearError(page, "TenantBinding.BarrierSeal");
  });
});

test.describe("Admin - Seal a Shamir tenant barrier", () => {
  test.use({
    mockState: lifecycleState({
      tenantBarriers: {
        default: { sealed: false, initialized: true, strategy: "shamir", shamir_threshold: 2, shamir_total: 3 },
      },
    }),
  });

  test("seal gives the holder-quorum path instead of a refused single-admin seal", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("tenant-seal-btn-default").click();

    const quorum = page.getByTestId("tenant-seal-quorum");
    await expect(quorum).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(quorum).toContainText("2 of 3");
    await expect(quorum).toContainText("qrdb tenant barrier-quorum submit --op seal --tenant-id default");
    // No single-admin seal is offered: no confirmation, no refused outcome.
    await expect(page.getByTestId("tenant-lifecycle-confirm")).not.toBeVisible();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveCount(0);

    await page.getByTestId("tenant-seal-quorum-close").click();
    await expect(quorum).toHaveCount(0);
  });

  test("an unreadable strategy falls back to the seal, whose refusal names the quorum", async ({ page }) => {
    await openTenants(page);
    await injectError(page, "TenantBinding.BarrierStatus", "status unavailable");
    await page.getByTestId("tenant-seal-btn-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    const outcome = page.getByTestId("tenant-lifecycle-outcome");
    await expect(outcome).toHaveAttribute("role", "alert", { timeout: LOAD_TIMEOUT });
    await expect(outcome).toContainText("requires a seal quorum of share holders");
    await expect(outcome).toContainText("a quorum of them seals it");
    await clearError(page, "TenantBinding.BarrierStatus");
  });
});

test.describe("Admin - Tenant with no status (desktop omits it)", () => {
  // A legacy record whose stored status is empty: the desktop binding omits
  // the field. pkg/tenant treats it as not active and lets an administrator
  // set any known status to repair it.
  test.use({
    mockState: lifecycleState({
      tenants: [
        {
          id: "default",
          name: "Default Tenant",
          quotas: null,
          created_at: "2026-01-01T00:00:00Z",
          updated_at: "2026-01-01T00:00:00Z",
        },
      ],
    }),
  });

  test("shows no status, offers every repair move and activates", async ({ page }) => {
    await openTenants(page);
    await expect(page.getByTestId("tenant-status-default")).toContainText("No status");
    await expect(page.getByTestId("tenant-status-default")).not.toContainText("Active");
    await expect(page.getByTestId("tenant-status-active-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-suspended-default")).toBeVisible();
    await expect(page.getByTestId("tenant-status-disabled-default")).toBeVisible();

    await page.getByTestId("tenant-status-active-default").click();
    await page.getByTestId("tenant-lifecycle-confirm-confirm").click();
    await expect(page.getByTestId("tenant-lifecycle-outcome")).toHaveText('Tenant "default" activated', { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-status-default")).toContainText("Active");
    await expect(page.getByTestId("tenant-status-active-default")).toHaveCount(0);
  });
});

test.describe("Admin - Deleted tenants (empty)", () => {
  test.use({ mockState: lifecycleState() });

  test("says no tenant has been deleted", async ({ page }) => {
    await openTenants(page);
    await expect(page.getByTestId("deleted-tenants")).toContainText("No tenants have been deleted.", { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("deleted-tenants-more")).toHaveCount(0);
  });

  test("a failing list says what failed and how to fix it", async ({ page }) => {
    await openTenants(page);
    await injectError(page, "TenantBinding.ListDeleted", "permission denied");
    await page.getByTestId("deleted-tenants-refresh").click();
    const err = page.getByTestId("deleted-tenants-error");
    await expect(err).toContainText("Could not list deleted tenants", { timeout: LOAD_TIMEOUT });
    await expect(err).toContainText("permission denied");
    await expect(err).toContainText("select Refresh");
    await clearError(page, "TenantBinding.ListDeleted");
    await page.getByTestId("deleted-tenants-refresh").click();
    await expect(err).toHaveCount(0, { timeout: LOAD_TIMEOUT });
  });
});

test.describe("Admin - Deleted tenants (paged)", () => {
  test.use({
    mockState: lifecycleState({
      deletedTenants: Array.from({ length: 55 }, (_, i) => tombstone(i)),
    }),
  });

  test("lists a page at a time and shows more on request", async ({ page }) => {
    await openTenants(page);
    const table = page.getByTestId("deleted-tenants-table");
    await expect(table.getByText("gone-000", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("gone-054", { exact: true })).toHaveCount(0);
    await page.getByTestId("deleted-tenants-more").click();
    await expect(table.getByText("gone-054", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("deleted-tenants-more")).toHaveCount(0);
  });
});

test.describe("Admin - Reconcile deleted tenants", () => {
  test.use({
    mockState: lifecycleState({
      deletedTenants: [tombstone(1), tombstone(2), tombstone(3)],
      reconcileReport: {
        inspected: 3,
        reclaimed: [{ tenant_id: "gone-001", path: "/data/tenants/gone-001" }],
        skipped: [{ tenant_id: "gone-002", reason: "no directory on this node" }],
        failed: [{ tenant_id: "gone-003", op: "remove", path: "/data/tenants/gone-003", error: "permission denied" }],
      },
    }),
  });

  test("asks first and reports removed, skipped and failed", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("deleted-tenants-reconcile").click();
    const dialog = page.getByTestId("deleted-tenants-reconcile-confirm");
    await expect(dialog).toBeVisible();
    await expect(dialog).toContainText("cannot be recovered");
    await page.getByTestId("deleted-tenants-reconcile-confirm-confirm").click();

    await expect(page.getByTestId("deleted-tenants-report-summary")).toContainText("Reconciled 3 deleted tenants", { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("deleted-tenants-report-summary")).toContainText("1 removed");
    await expect(page.getByTestId("deleted-tenants-report-reclaimed")).toContainText("/data/tenants/gone-001");
    await expect(page.getByTestId("deleted-tenants-report-skipped")).toContainText("no directory on this node");
    await expect(page.getByTestId("deleted-tenants-report-failed")).toContainText("remove failed: permission denied");
    await expect(page.getByTestId("deleted-tenants-report")).toContainText("then reconcile again");
  });

  test("cancel runs nothing", async ({ page }) => {
    await openTenants(page);
    await page.getByTestId("deleted-tenants-reconcile").click();
    await page.getByTestId("deleted-tenants-reconcile-confirm-cancel").click();
    await expect(page.getByTestId("deleted-tenants-reconcile-confirm")).not.toBeVisible();
    await expect(page.getByTestId("deleted-tenants-report")).toHaveCount(0);
  });

  test("a refused reconcile says what failed and how to fix it", async ({ page }) => {
    await openTenants(page);
    await injectError(page, "TenantBinding.ReconcileDeleted", "permission denied");
    await page.getByTestId("deleted-tenants-reconcile").click();
    await page.getByTestId("deleted-tenants-reconcile-confirm-confirm").click();
    const err = page.getByTestId("deleted-tenants-reconcile-error");
    await expect(err).toContainText("Could not reconcile deleted tenants", { timeout: LOAD_TIMEOUT });
    await expect(err).toContainText("permission denied");
    await expect(err).toContainText("then retry");
    await expect(page.getByTestId("deleted-tenants-report")).toHaveCount(0);
    await clearError(page, "TenantBinding.ReconcileDeleted");
  });
});
