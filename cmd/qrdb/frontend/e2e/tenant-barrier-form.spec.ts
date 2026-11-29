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
 * Tenant sheet barrier-form guards.
 *
 * Regression guards for the per-tenant barrier UI:
 *   - Create Tenant defaults the isolation type to "prefix" (works without a
 *     configured volume pool; barrier isolation requires storage.volume_pools).
 *   - The Initialize Barrier form offers a strategy selector (none/passphrase/
 *     shamir) per the platform architecture, defaulting to passphrase. The
 *     passphrase strategy collects + confirms a passphrase (the form previously
 *     sent only threshold/shares with no passphrase, which the server rejected);
 *     the shamir strategy collects M-of-N shares.
 */

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import type { Locator, Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

async function navigateToTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Dashboard"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Tenants").click();
  await expect(
    page.locator(".breadcrumbs").getByText("Tenants"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Opens the seeded tenant's sheet on the Barrier tab and picks an action. */
async function openBarrierAction(page: Page, action: string): Promise<Locator> {
  await navigateToTenants(page);
  await page.getByTestId("tenants-table").locator("tr").filter({ hasText: "default" }).first().click();
  const sheet = page.getByTestId("tenant-sheet");
  await sheet.getByRole("tab", { name: "Barrier" }).click({ timeout: LOAD_TIMEOUT });
  // The status picks the default action; choose after it loads.
  await expect(sheet.getByTestId("tenant-barrier-status")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByTestId("tenant-barrier-action").getByRole("radio", { name: action }).click();
  return sheet;
}

test.describe("Admin - Tenant barrier form", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("Create Tenant defaults isolation type to prefix", async ({ page }) => {
    await navigateToTenants(page);
    const main = page.locator("main");

    await main.getByRole("button", { name: "Create Tenant" }).click();
    await expect(page.locator("h2").filter({ hasText: "Create Tenant" })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });

    // The isolation <select> must default to the pool-free "prefix" strategy.
    await expect(main.locator("select")).toHaveValue("prefix");
  });

  test("Initialize Barrier form offers a strategy selector; fields adapt per strategy", async ({
    page,
  }) => {
    const main = await openBarrierAction(page, "Initialize");
    await expect(main.getByTestId("tenant-barrier-init")).toBeVisible({ timeout: LOAD_TIMEOUT });

    // All three strategy choices are offered (none / passphrase / shamir).
    await expect(main.getByTestId("barrier-strategy-none")).toBeVisible();
    await expect(main.getByTestId("barrier-strategy-passphrase")).toBeVisible();
    await expect(main.getByTestId("barrier-strategy-shamir")).toBeVisible();

    // Default is passphrase: passphrase fields shown, shamir inputs hidden.
    await expect(main.locator("#barrier-passphrase")).toBeVisible();
    await expect(main.locator("#barrier-passphrase-confirm")).toBeVisible();
    await expect(main.locator("#barrier-threshold")).toHaveCount(0);
    await expect(main.locator("#barrier-shares")).toHaveCount(0);

    // Submit gated until a valid (>=8 char, matching) passphrase is entered.
    const submit = main.getByTestId("tenant-barrier-init-submit");
    await expect(submit).toBeDisabled();
    await main.locator("#barrier-passphrase").fill("tenant-secret-1");
    await main.locator("#barrier-passphrase-confirm").fill("tenant-secret-1");
    await expect(submit).toBeEnabled();

    // Switch to Shamir: M/N inputs appear, passphrase inputs disappear.
    await main.getByTestId("barrier-strategy-shamir").click();
    await expect(main.locator("#barrier-threshold")).toBeVisible();
    await expect(main.locator("#barrier-shares")).toBeVisible();
    await expect(main.locator("#barrier-passphrase")).toHaveCount(0);
    await expect(submit).toBeEnabled();

    // Switch to None: no credential inputs; submit is allowed.
    await main.getByTestId("barrier-strategy-none").click();
    await expect(main.locator("#barrier-passphrase")).toHaveCount(0);
    await expect(main.locator("#barrier-threshold")).toHaveCount(0);
    await expect(submit).toBeEnabled();
  });
});
