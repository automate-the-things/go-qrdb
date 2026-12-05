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

// The roles page's built-in role reconcile against a live qrdbd, in the
// browser (RestClient), on a single-node Raft daemon and on a standalone
// daemon (ruling 1350):
//
//   - the system admin reconciles their own tenant (agreement on a fresh
//     daemon) and runs the pass across every tenant, which reports the
//     system tenant and a tenant created for the test and fails none;
//   - a tenant admin's pass is refused by the server ("cannot reconcile_all
//     on roles": the cross-scope roles:reconcile_all is held only by the
//     system tenant's admin) and the page shows the server's
//     message as an error toast and no report; their own-tenant reconcile
//     succeeds.
//
// Built-in roles are immutable on main: requireCanonicalSystemRole refuses
// an update of a built-in role's permissions, so a live daemon never holds a
// drifted built-in role. The "created" and "updated" rows of the report are
// proven in the mocked desktop tier (e2e/admin-roles.spec.ts, describe
// "Reconcile built-in roles"), not here.

import { test, expect, type Page } from "@playwright/test";
import {
  daemonRequest,
  freshKeyAndCSR,
  startDaemon,
  stopDaemon,
  UI_BASE_URL,
  waitForHealthy,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

const MODES = ["raft", "standalone"] as const;
type Mode = (typeof MODES)[number];

const EXTRA_TENANT = "e2e-reconcile";
const TENANT = "e2e-reconcile-ta";

let daemon: DomDaemon | null = null;

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Asserts the daemon runs in the mode the spec asked for. */
async function expectMode(d: DomDaemon, mode: Mode): Promise<void> {
  const caps = await daemonRequest(d.adminUrl, "GET", "/capabilities", undefined, d.systemAdmin);
  expect(caps.status, caps.text).toBe(200);
  expect((caps.json as { mode?: string }).mode).toBe(mode);
}

/** Loads the app shell fresh from the daemon and opens the Roles page. */
async function openRoles(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  const roles = page.locator('aside button[title="Roles"]');
  await expect(roles).toBeVisible({ timeout: 20_000 });
  await roles.click();
  await expect(page.getByTestId("role-reconcile-tenant-btn")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Opens the confirm step of one reconcile and confirms it. */
async function confirmReconcile(page: Page, scope: "tenant" | "all"): Promise<void> {
  await page.getByTestId(scope === "tenant" ? "role-reconcile-tenant-btn" : "role-reconcile-all-btn").click();
  const dialog = page.getByTestId("role-reconcile-confirm");
  await expect(dialog).toBeVisible();
  await dialog.getByTestId("role-reconcile-confirm-confirm").click();
}

/** Expects the report and fails with the error toasts on screen if absent. */
async function expectReport(page: Page): Promise<ReturnType<Page["getByTestId"]>> {
  const report = page.getByTestId("role-reconcile-report");
  try {
    await expect(report).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const errors = await page.locator(".toast .alert-error").allInnerTexts();
    throw new Error(`expected the reconcile report; error toasts: ${JSON.stringify(errors)}\n${err}`, {
      cause: err,
    });
  }
  return report;
}

for (const mode of MODES) {
  test.describe(`roles reconcile round-trip (${mode})`, () => {
    test("system admin reconciles their tenant and every tenant (UI ↔ live daemon)", async ({ page }) => {
      test.setTimeout(120_000);
      // Auth off; "none-committed" (not "none") so the daemon runs the seal
      // subsystem that tenant onboarding needs, opened by the first-boot
      // ceremony ("qrdb init") as tenant-management.spec.ts does.
      daemon = await startDaemon({ seal: "none-committed", mode });
      const d = daemon;
      const init = await daemonRequest(d.adminUrl, "POST", "/v1/ceremony/initialize", {
        so_pin: "dom-reconcile-so-pin",
        user_pin: "dom-reconcile-user-pin",
        admin_generate: true,
      });
      expect(init.status, init.text).toBeLessThan(300);
      await waitForHealthy(d);
      await expectMode(d, mode);

      // --- 1. Own tenant: a fresh daemon's built-in roles already agree. -----
      await openRoles(page);
      await confirmReconcile(page, "tenant");
      let report = await expectReport(page);
      await expect(report.getByTestId("role-reconcile-agree")).toHaveText(
        "Built-in roles already agree with this server",
      );
      await expect(report.getByTestId("role-reconcile-row")).toHaveCount(0);
      // The list re-fetched after the call still holds the built-in roles.
      await expect(page.getByRole("cell", { name: "System" }).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
      await page.getByTestId("role-reconcile-report-close").click();
      await expect(report).toHaveCount(0);

      // --- 2. A second tenant, then the pass over every tenant. --------------
      const created = await daemonRequest(d.adminUrl, "POST", "/v1/tenants", {
        id: EXTRA_TENANT,
        name: EXTRA_TENANT,
        isolation_type: "prefix",
        admin_username: `${EXTRA_TENANT}-admin`,
        admin_csr_pem: freshKeyAndCSR(`${EXTRA_TENANT}-admin`).csrPem,
      });
      expect(created.status, created.text).toBeLessThan(300);

      await openRoles(page);
      await confirmReconcile(page, "all");
      report = await expectReport(page);
      await expect(report.locator('[data-testid="role-reconcile-tenant"][data-tenant-id="system"]')).toBeVisible();
      await expect(
        report.locator(`[data-testid="role-reconcile-tenant"][data-tenant-id="${EXTRA_TENANT}"]`),
      ).toBeVisible();
      await expect(report.getByTestId("role-reconcile-failed")).toHaveCount(0);
      await expect(report.getByTestId("role-reconcile-partial")).toHaveCount(0);
      await expect(page.locator(".toast .alert-error")).toHaveCount(0);
    });

    test("a tenant admin's pass is refused by the server; their own tenant reconciles", async ({ page }) => {
      test.setTimeout(120_000);
      daemon = await startDaemon({ seal: "none-committed", mode, tenantAdmin: { tenant: TENANT } });
      const d = daemon;
      await expectMode(d, mode);

      // What the server answers this caller, to compare with the toast.
      const direct = await daemonRequest(
        d.adminUrl,
        "POST",
        "/roles/reconcile/all-tenants",
        {},
        d.tenantAdmin,
      );
      expect(direct.status, direct.text).toBe(403);
      const serverError = (direct.json as { error?: string }).error ?? "";
      expect(serverError).toContain("cannot reconcile_all on roles");

      await openRoles(page);
      await confirmReconcile(page, "all");
      await expect(page.locator(".toast .alert-error").last()).toContainText(serverError, {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("role-reconcile-report")).toHaveCount(0);

      await confirmReconcile(page, "tenant");
      const report = await expectReport(page);
      await expect(report.locator(`[data-testid="role-reconcile-tenant"][data-tenant-id="${TENANT}"]`)).toBeVisible();
      await expect(report.getByTestId("role-reconcile-agree")).toBeVisible();
    });
  });
}
