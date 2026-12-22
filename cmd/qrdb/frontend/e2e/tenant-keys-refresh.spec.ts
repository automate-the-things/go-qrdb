/**
 * Tenant keys (#/keys/tenant): a Refresh that fails after a successful load
 * shows its error and drops the keyring last read, so an operator never sees
 * stale versions or a stale current version as if they were current.
 */
import { webTest, expect } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 15_000;

webTest("a failed refresh shows its error and no stale keyring", async ({ page }) => {
  let sealed = false;
  await page.route("**/v1/dek/status**", (route) =>
    sealed
      ? route.fulfill({ status: 503, contentType: "application/json", body: '{"error":"tenant sealed"}' })
      : route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            tenant_id: "t1",
            algorithm: "AES-256-GCM",
            current_version: 2,
            versions: [
              { version: 1, created_at: "2026-12-01T00:00:00Z" },
              { version: 2, created_at: "2026-12-02T00:00:00Z" },
            ],
          }),
        }),
  );
  await page.goto("/");
  const nav = page.locator("aside").getByRole("button", { name: "Tenant keys", exact: true });
  await expect(nav).toBeVisible({ timeout: LOAD_TIMEOUT });
  await nav.click();

  await expect(page.getByTestId("tenant-keys-current")).toHaveText("2", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-keys-version-1")).toBeVisible();
  await expect(page.getByTestId("tenant-keys-error")).toHaveCount(0);

  sealed = true;
  await page.getByTestId("tenant-keys-refresh").click();

  await expect(page.getByTestId("tenant-keys-error")).toContainText("The tenant is sealed", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-keys-current")).toHaveCount(0);
  await expect(page.getByTestId("tenant-keys-version-1")).toHaveCount(0);
  await expect(page.getByTestId("tenant-keys-version-2")).toHaveCount(0);
  await expect(page.getByTestId("tenant-keys-rotate")).toBeDisabled();

  sealed = false;
  await page.getByTestId("tenant-keys-refresh").click();
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("2", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-keys-error")).toHaveCount(0);
});
