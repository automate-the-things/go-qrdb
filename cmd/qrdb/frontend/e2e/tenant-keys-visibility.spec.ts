/**
 * Tenant keys (#/keys/tenant) is offered only to a caller the server allows
 * dek:status: the view's probe (client.dek.status) hides it on a 401 or 403,
 * on the web (REST) transport and on the desktop (Wails) transport alike.
 * Any other failure keeps the view, so the page can show its own error.
 */
import type { Page } from "@playwright/test";
import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import { webTest, expect as webExpect } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 15_000;

async function expectTenantKeysNav(page: Page, offered: boolean): Promise<void> {
  const aside = page.locator("aside");
  // The shell is loaded once an always-offered admin item shows.
  await expect(aside.getByText("Seal Manager", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  const nav = aside.getByRole("button", { name: "Tenant keys", exact: true });
  if (offered) {
    await expect(nav).toBeVisible({ timeout: LOAD_TIMEOUT });
  } else {
    await expect(nav).toHaveCount(0, { timeout: LOAD_TIMEOUT });
  }
}

test.describe("desktop: Tenant keys offered to a caller allowed dek:status", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows the Tenant keys item", async ({ page }) => {
    await page.goto("/");
    await expectTenantKeysNav(page, true);
  });
});

test.describe("desktop: Tenant keys hidden from a caller refused dek:status", () => {
  test.use({
    mockState: { ...secondLaunchEmbeddedState, errors: { "TenantBinding.DEKStatus": "permission denied: dek:status" } },
  });

  test("hides the Tenant keys item", async ({ page }) => {
    await page.goto("/");
    await expectTenantKeysNav(page, false);
  });
});

test.describe("desktop: Tenant keys hidden from an unauthenticated caller", () => {
  test.use({
    mockState: {
      ...secondLaunchEmbeddedState,
      errors: { "TenantBinding.DEKStatus": "unauthenticated: credential refused" },
    },
  });

  test("hides the Tenant keys item", async ({ page }) => {
    await page.goto("/");
    await expectTenantKeysNav(page, false);
  });
});

test.describe("desktop: Tenant keys kept when the keyring read fails otherwise", () => {
  test.use({
    mockState: {
      ...secondLaunchEmbeddedState,
      errors: { "TenantBinding.DEKStatus": "keyring unavailable: tenant sealed" },
    },
  });

  test("keeps the Tenant keys item", async ({ page }) => {
    await page.goto("/");
    await expectTenantKeysNav(page, true);
  });
});

webTest.describe("web: Tenant keys visibility follows the dek:status probe", () => {
  async function answerStatus(page: Page, status: number): Promise<void> {
    await page.route("**/v1/dek/status**", (route) =>
      status === 200
        ? route.fulfill({
            status: 200,
            contentType: "application/json",
            body: JSON.stringify({ tenant_id: "t1", algorithm: "AES-256-GCM", current_version: 0, versions: [] }),
          })
        : route.fulfill({ status, contentType: "application/json", body: '{"error":"refused"}' }),
    );
  }

  async function expectWebNav(page: Page, offered: boolean): Promise<void> {
    const aside = page.locator("aside");
    await webExpect(aside.getByText("Seal Manager", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    const nav = aside.getByRole("button", { name: "Tenant keys", exact: true });
    if (offered) {
      await webExpect(nav).toBeVisible({ timeout: LOAD_TIMEOUT });
    } else {
      await webExpect(nav).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    }
  }

  webTest("shows the item to a caller allowed dek:status", async ({ page }) => {
    await answerStatus(page, 200);
    await page.goto("/");
    await expectWebNav(page, true);
  });

  webTest("hides the item from a caller refused dek:status (403)", async ({ page }) => {
    await answerStatus(page, 403);
    await page.goto("/");
    await expectWebNav(page, false);
  });

  webTest("hides the item from an unauthenticated caller (401)", async ({ page }) => {
    await answerStatus(page, 401);
    await page.goto("/");
    await expectWebNav(page, false);
  });
});
