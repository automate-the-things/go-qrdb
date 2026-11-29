// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The desktop app has no binding for the deleted-tenants routes: the section
 * says so and offers no reconcile.
 */

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

test.describe("Admin - deleted tenants (desktop)", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("the section names the REST API and has no reconcile", async ({ page }) => {
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Dashboard")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.locator("aside").getByText("Tenants").click();
    const section = page.getByTestId("deleted-tenants");
    await expect(section.getByTestId("deleted-tenants-unsupported")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(section.getByTestId("deleted-tenants-reconcile")).toHaveCount(0);
  });
});
