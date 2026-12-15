// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Access > Tenants barrier sheets (row 1793). Each per-tenant barrier action
 * opens a ui Sheet addressed by `?sheet=<kind>-<tenant id>`:
 *   - a deep link to each sheet opens it for that tenant;
 *   - closing a sheet clears `?sheet` from the URL;
 *   - the Encryption barriers section opens each sheet from its button.
 */

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import type { MockState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;
const TENANT = "default";

/** The default tenant with a sealed passphrase barrier, so the unseal sheet shows its form. */
const state: MockState = {
  ...secondLaunchEmbeddedState,
  tenantBarriers: {
    [TENANT]: {
      sealed: true,
      initialized: true,
      strategy: "passphrase",
      passphrase: "tenant-pass",
    },
  },
};

/** Each barrier sheet: its query kind, its sheet testid, its title and a control it shows. */
const sheets = [
  {
    kind: "barrier-init",
    testid: "tenant-barrier-init-sheet",
    title: `Initialize Barrier — ${TENANT}`,
    button: `tenant-barrier-init-btn-${TENANT}`,
    control: "barrier-strategy-passphrase",
  },
  {
    kind: "holders",
    testid: "tenant-holders-panel",
    title: `Share Holders — ${TENANT}`,
    button: `tenant-holders-btn-${TENANT}`,
    control: "tenant-holder-enrol-toggle",
  },
  {
    kind: "unseal",
    testid: "tenant-unseal-sheet",
    title: `Unseal Barrier — ${TENANT}`,
    button: `tenant-unseal-btn-${TENANT}`,
    control: "tenant-unseal-passphrase",
  },
  {
    kind: "enable-encryption",
    testid: "tenant-enable-encryption-wizard",
    title: `Enable Encryption — ${TENANT}`,
    button: `tenant-enable-encryption-btn-${TENANT}`,
    control: "tenant-enable-encryption-strategy",
  },
] as const;

/** Opens Access > Tenants from the shell, as a user would. */
async function openTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

test.describe("Access > Tenants - barrier sheets", () => {
  test.use({ mockState: state });

  for (const s of sheets) {
    test(`?sheet=${s.kind}-${TENANT} opens the ${s.kind} sheet and closing clears the query`, async ({
      page,
    }) => {
      await page.goto(`/#/access/tenants?sheet=${s.kind}-${TENANT}`);

      const sheet = page.getByTestId(s.testid);
      await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(sheet.getByRole("heading", { name: s.title })).toBeVisible();
      await expect(sheet.getByTestId(s.control)).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.getByTestId(`${s.testid}-close`).click();
      await expect(sheet).toHaveCount(0);
      await expect(page).not.toHaveURL(/sheet=/);
    });

    test(`the Encryption barriers section opens the ${s.kind} sheet`, async ({ page }) => {
      await openTenants(page);

      const actions = page.getByTestId("tenant-barrier-actions");
      await expect(actions.getByRole("heading", { name: "Encryption barriers" })).toBeVisible();
      await actions.getByTestId(s.button).click();

      await expect(page).toHaveURL(new RegExp(`[?&]sheet=${s.kind}-${TENANT}$`));
      const sheet = page.getByTestId(s.testid);
      await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(sheet.getByRole("heading", { name: s.title })).toBeVisible();
    });
  }

  test("an unknown sheet kind or a missing tenant id opens no barrier sheet", async ({ page }) => {
    await page.goto(`/#/access/tenants?sheet=rotate-${TENANT}`);
    await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    for (const s of sheets) await expect(page.getByTestId(s.testid)).toHaveCount(0);

    await page.goto("/#/access/tenants?sheet=unseal-");
    await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    for (const s of sheets) await expect(page.getByTestId(s.testid)).toHaveCount(0);
  });

  test("irreversible steps ask for confirmation before any call", async ({ page }) => {
    await page.goto(`/#/access/tenants?sheet=barrier-init-${TENANT}`);
    const init = page.getByTestId("tenant-barrier-init-sheet");
    await expect(init).toBeVisible({ timeout: LOAD_TIMEOUT });
    await init.locator("#barrier-passphrase").fill("tenant-passphrase");
    await init.locator("#barrier-passphrase-confirm").fill("tenant-passphrase");
    await page.getByTestId("tenant-barrier-init-submit").click();
    await expect(page.getByTestId("tenant-barrier-init-confirm")).toBeVisible();
    await page.getByTestId("tenant-barrier-init-confirm-cancel").click();
    await expect(page.getByTestId("tenant-barrier-init-confirm")).not.toBeVisible();
    await expect(init).toBeVisible();

    await page.goto(`/#/access/tenants?sheet=enable-encryption-${TENANT}`);
    const enable = page.getByTestId("tenant-enable-encryption-wizard");
    await expect(enable).toBeVisible({ timeout: LOAD_TIMEOUT });
    await enable.getByTestId("tenant-enable-encryption-passphrase").fill("tenant-passphrase");
    await page.getByTestId("tenant-enable-encryption-submit").click();
    await expect(page.getByTestId("tenant-enable-encryption-confirm")).toBeVisible();
    await page.getByTestId("tenant-enable-encryption-confirm-cancel").click();
    await expect(page.getByTestId("tenant-enable-encryption-progress")).toHaveCount(0);
    await expect(enable).toBeVisible();
  });
});
