/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Delegation policies on the tenant detail page (CertBinding.
 * PutDelegationPolicy, ListDelegationPolicies and DeleteDelegationPolicy).
 * The API acts only on the caller's own tenant, so the write controls are
 * offered only on a page proven to be the caller's own tenant, and the
 * proof is taken again right before every write.
 */

import { test, expect, secondLaunchEmbeddedState, injectError, clearError, updateMockState } from "./fixtures/wails-mock.ts";
import type { MockState, MockDelegationPolicy } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const baseState: MockState = { ...secondLaunchEmbeddedState, trustAnchors: {}, delegationPolicies: [] };

async function openTenantList(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

async function openDefaultTenant(page: Page, listOpen = false): Promise<void> {
  if (!listOpen) {
    await openTenantList(page);
  }
  await page.locator("tbody tr").filter({ hasText: "default" }).first().locator("td").nth(1).click();
  await expect(page.getByRole("heading", { name: "Delegation Policies" })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

const DELEGATION_METHODS = ["ListDelegationPolicies", "PutDelegationPolicy", "DeleteDelegationPolicy"] as const;

/**
 * Records every CertBinding delegation-policy call from now on, and every
 * browser request to the REST delegation-policy paths. Install it on the
 * tenant list, before the tenant page opens.
 */
async function spyDelegationCalls(page: Page): Promise<string[]> {
  const restCalls: string[] = [];
  page.on("request", (req) => {
    if (req.url().includes("/certs/delegate/policies")) {
      restCalls.push(`${req.method()} ${req.url()}`);
    }
  });
  await page.evaluate((methods: readonly string[]) => {
    type Fn = (...args: unknown[]) => Promise<unknown>;
    const w = window as unknown as {
      go: { main: { CertBinding: Record<string, Fn> } };
      __DELEGATION_CALLS__?: string[];
    };
    w.__DELEGATION_CALLS__ = [];
    const binding = w.go.main.CertBinding;
    for (const m of methods) {
      const original = binding[m]!;
      binding[m] = (...args: unknown[]) => {
        w.__DELEGATION_CALLS__!.push(m);
        return original.apply(binding, args);
      };
    }
  }, DELEGATION_METHODS);
  return restCalls;
}

/** Returns the CertBinding delegation-policy calls recorded by spyDelegationCalls. */
async function delegationCalls(page: Page): Promise<string[]> {
  return page.evaluate(() => {
    const w = window as unknown as { __DELEGATION_CALLS__?: string[] };
    if (w.__DELEGATION_CALLS__ === undefined) {
      throw new Error("spyDelegationCalls was not installed");
    }
    return w.__DELEGATION_CALLS__;
  });
}

async function storedPolicies(page: Page): Promise<MockDelegationPolicy[]> {
  return page.evaluate(() => {
    const w = window as unknown as { __QRDB_MOCK_STATE__: { delegationPolicies?: MockDelegationPolicy[] } };
    return w.__QRDB_MOCK_STATE__.delegationPolicies ?? [];
  });
}

test.describe("Admin - Tenant delegation policies", () => {
  test.describe("own tenant", () => {
    test.use({ mockState: baseState });

    test("add, list and delete a policy on the caller's own tenant", async ({ page }) => {
      await openTenantList(page);
      await spyDelegationCalls(page);
      await openDefaultTenant(page, true);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByText("No delegation policies.")).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.getByTestId("delegation-policy-principal").fill("svc-ci");
      await page.getByTestId("delegation-policy-scope").fill("kv:get, kv:put");
      await page.getByTestId("delegation-policy-ttl").fill("2h");
      await page.getByTestId("add-delegation-policy-btn").click();

      const row = page.getByTestId("delegation-policies-table").locator("tbody tr").filter({ hasText: "svc-ci" });
      await expect(row).toContainText("kv:get, kv:put", { timeout: LOAD_TIMEOUT });
      await expect(row).toContainText("2h0m0s");
      await expect(page.getByTestId("delegation-policy-principal")).toHaveValue("");

      await row.getByTestId("delete-delegation-policy-btn").click();
      await page.locator("dialog").getByRole("button", { name: "Delete", exact: true }).click();
      await expect(page.getByText("No delegation policies.")).toBeVisible({ timeout: LOAD_TIMEOUT });
      expect(await storedPolicies(page)).toEqual([]);
      // The spy sees the card's calls on a proven page, so its empty record
      // on a non-own page means no call was made.
      expect(await delegationCalls(page)).toEqual(
        expect.arrayContaining(["ListDelegationPolicies", "PutDelegationPolicy", "DeleteDelegationPolicy"]),
      );
    });

    test("a refused list shows the reason, never an empty list", async ({ page }) => {
      await openTenantList(page);
      await injectError(page, "CertBinding.ListDelegationPolicies", "the system tenant cannot delegate");
      await openDefaultTenant(page, true);
      await expect(page.getByTestId("delegation-policies-error")).toContainText("the system tenant cannot delegate", {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByText("No delegation policies.")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-table")).toHaveCount(0);
      await clearError(page, "CertBinding.ListDelegationPolicies");
    });

    test("losing the proof before a write sends nothing and removes the controls", async ({ page }) => {
      await openDefaultTenant(page);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
      await page.getByTestId("delegation-policy-principal").fill("svc-ci");

      await updateMockState(page, { callerTenant: "acme" });
      await page.getByTestId("add-delegation-policy-btn").click();

      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("add-delegation-policy-form")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-not-own")).toHaveText("Can't confirm this is your tenant.");
      expect(await storedPolicies(page)).toEqual([]);
    });
  });

  test.describe("own tenant with a policy", () => {
    test.use({
      mockState: {
        ...baseState,
        delegationPolicies: [{ tenantID: "default", principal: "svc-own", scope: ["kv:get"], ttl: "1h0m0s" }],
      },
    });

    test("losing the proof before a delete sends nothing and removes the controls", async ({ page }) => {
      await openTenantList(page);
      await openDefaultTenant(page, true);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
      const row = page.getByTestId("delegation-policies-table").locator("tbody tr").filter({ hasText: "svc-own" });
      await row.getByTestId("delete-delegation-policy-btn").click();

      await injectError(page, "TenantBinding.ListTrustAnchors", "permission denied");
      await page.locator("dialog").getByRole("button", { name: "Delete", exact: true }).click();

      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("delete-delegation-policy-btn")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-not-own")).toHaveText("Can't confirm this is your tenant.");
      await expect(page.getByTestId("delegation-policies-table")).toHaveCount(0);
      expect((await storedPolicies(page)).map((p) => p.principal)).toEqual(["svc-own"]);
      await clearError(page, "TenantBinding.ListTrustAnchors");
    });
  });

  test.describe("foreign rows", () => {
    test.use({
      mockState: {
        ...baseState,
        delegationPolicies: [
          { tenantID: "default", principal: "svc-own", scope: ["kv:get"], ttl: "1h0m0s" },
          { tenantID: "acme", principal: "svc-foreign", scope: ["kv:get"], ttl: "1h0m0s" },
        ],
      },
    });

    test("a row for another tenant is never shown", async ({ page }) => {
      await openDefaultTenant(page);
      const table = page.getByTestId("delegation-policies-table");
      await expect(table).toContainText("svc-own", { timeout: LOAD_TIMEOUT });
      await expect(table).not.toContainText("svc-foreign");
    });
  });

  test.describe("another tenant's page", () => {
    test.use({
      mockState: {
        ...baseState,
        callerTenant: "acme",
        delegationPolicies: [{ tenantID: "default", principal: "svc-x", scope: ["kv:get"], ttl: "1h0m0s" }],
      },
    });

    test("a non-own tenant page shows can't confirm and calls nothing", async ({ page }) => {
      await openTenantList(page);
      const restCalls = await spyDelegationCalls(page);
      await openDefaultTenant(page, true);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("delegation-policies-not-own")).toHaveText("Can't confirm this is your tenant.");
      await expect(page.getByTestId("delegation-policies-table")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-empty")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-error")).toHaveCount(0);
      expect(await delegationCalls(page)).toEqual([]);
      expect(restCalls).toEqual([]);
    });

    test("add is not offered", async ({ page }) => {
      await openTenantList(page);
      await spyDelegationCalls(page);
      await openDefaultTenant(page, true);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("add-delegation-policy-form")).toHaveCount(0);
      await expect(page.getByTestId("add-delegation-policy-btn")).toHaveCount(0);
      await expect(page.getByTestId("delegation-policies-not-own")).toBeVisible();
      expect(await delegationCalls(page)).toEqual([]);
      expect((await storedPolicies(page)).map((p) => p.principal)).toEqual(["svc-x"]);
    });

    test("delete is not offered", async ({ page }) => {
      await openTenantList(page);
      await spyDelegationCalls(page);
      await openDefaultTenant(page, true);
      await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("delegation-policies-not-own")).toBeVisible();
      await expect(page.getByTestId("delete-delegation-policy-btn")).toHaveCount(0);
      expect(await delegationCalls(page)).toEqual([]);
      expect((await storedPolicies(page)).map((p) => p.principal)).toEqual(["svc-x"]);
    });
  });
});
