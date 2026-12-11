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
 * Own-tenant proof (lib/ownTenant.ts): the tenant detail page asks the
 * server whether it is the caller's own tenant and exposes the answer as
 * data-own-tenant on the page root. Only a server success proves it.
 */

import { test, expect, secondLaunchEmbeddedState, injectError } from "./fixtures/wails-mock.ts";
import type { MockState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

async function openTenantList(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

async function openDefaultTenant(page: Page): Promise<void> {
  await page.locator("tbody tr").filter({ hasText: "default" }).first().locator("td").nth(1).click();
  await expect(page.getByRole("heading", { name: "Trust Anchors" })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

const root = (page: Page) => page.locator("[data-own-tenant]");

test.describe("Admin - Tenant own-tenant proof", () => {
  test.describe("own tenant", () => {
    test.use({ mockState: { ...secondLaunchEmbeddedState, trustAnchors: {} } satisfies MockState });

    test("the caller's own tenant is proven", async ({ page }) => {
      await openTenantList(page);
      await openDefaultTenant(page);
      await expect(root(page)).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
    });

    test("a failing proof read is not proven", async ({ page }) => {
      await openTenantList(page);
      await injectError(page, "TenantBinding.ListTrustAnchors", "permission denied");
      await openDefaultTenant(page);
      await expect(root(page)).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
    });
  });

  test.describe("another tenant", () => {
    test.use({
      mockState: { ...secondLaunchEmbeddedState, trustAnchors: {}, callerTenant: "acme" } satisfies MockState,
    });

    test("another tenant's page is not proven", async ({ page }) => {
      await openTenantList(page);
      await openDefaultTenant(page);
      await expect(root(page)).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
    });
  });
});
