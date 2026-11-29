// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;
type Page = import("@playwright/test").Page;

/** Navigate to the Backups page. */
async function navigateToBackups(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Backups", { exact: true }).click();
  await expect(page.getByTestId("backups-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Creates a backup through the create sheet. */
async function createBackup(page: Page, destination: string): Promise<void> {
  await page.getByTestId("backups-create").click();
  const sheet = page.getByTestId("backup-create-sheet");
  await expect(sheet.getByRole("heading", { name: "Create backup" })).toBeVisible();
  await sheet.getByLabel("Destination").fill(destination);
  await sheet.getByRole("button", { name: "Create backup" }).click();
}

async function createAndOpen(page: Page, destination: string): Promise<void> {
  await createBackup(page, destination);
  await expect(page.getByText(/Backup backup-\d+ created/)).toBeVisible({ timeout: 5_000 });
  await page.getByTestId("backups-table").locator("tbody tr").first().click();
  await expect(page).toHaveURL(/sheet=backup-backup-\d+/);
}

test.describe("Backups page", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows the empty state when there are no backups", async ({ page }) => {
    await navigateToBackups(page);

    await expect(page.getByText("No backups yet. Create a backup to protect the cluster's data.")).toBeVisible();
  });

  test("create a backup and see it in the table", async ({ page }) => {
    await navigateToBackups(page);
    await createBackup(page, "/var/backups/qrdb/b1");

    await expect(page.getByText(/Backup backup-\d+ created/)).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("backups-table").getByText("backup-001")).toBeVisible();
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("an empty destination is refused before any call", async ({ page }) => {
    await navigateToBackups(page);
    await page.getByTestId("backups-create").click();
    await page.getByTestId("backup-create-submit").click();

    await expect(page.getByText("Enter where to write the backup")).toBeVisible();
  });

  test("choosing no encryption warns about plaintext", async ({ page }) => {
    await navigateToBackups(page);
    await page.getByTestId("backups-create").click();
    await page.getByTestId("backup-create-sheet").getByLabel("Encryption").selectOption("none");

    await expect(page.getByTestId("backup-plaintext-warning")).toBeVisible();
    await expect(page.getByTestId("backup-create-sheet").getByLabel("Key file name")).toHaveCount(0);
  });

  test("clicking a backup row opens its sheet with the actions", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b2");

    const sheet = page.getByTestId("backup-detail-sheet");
    await expect(sheet.getByRole("button", { name: "Verify backup" })).toBeVisible();
    await expect(sheet.getByRole("button", { name: "Restore backup" })).toBeVisible();
    await expect(sheet.getByRole("button", { name: "Delete backup" })).toBeVisible();
  });

  test("verify backup shows the result", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b3");

    await page.getByTestId("backup-verify").click();
    await expect(page.getByText(/Backup backup-\d+ verified/)).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("backup-verify-result")).toContainText("Checksum verified.");
  });

  test("restore backup asks to confirm, then restores", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b4");

    await page.getByTestId("backup-restore").click();
    await expect(page).toHaveURL(/sheet=restore-backup-\d+/);
    await page.getByTestId("backup-restore-submit").click();
    const confirm = page.getByTestId("backup-restore-confirm");
    await confirm.getByRole("button", { name: "Restore backup" }).click();

    await expect(page.getByText(/Backup backup-\d+ restored: 3 shard\(s\) in 1\.2s/)).toBeVisible({ timeout: 5_000 });
  });

  test("restore refuses target shards that are not ids", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b4b");

    await page.getByTestId("backup-restore").click();
    await page.getByLabel("Target shards").fill("1, two");
    await page.getByTestId("backup-restore-submit").click();

    await expect(page.getByText("Enter shard ids separated by commas")).toBeVisible();
    await expect(page.getByTestId("backup-restore-confirm").getByRole("button", { name: "Restore backup" })).toBeHidden();
  });

  test("delete backup removes it from the table", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b5");

    await page.getByTestId("backup-delete").click();
    const confirm = page.getByTestId("backup-delete-confirm");
    await expect(confirm.getByRole("heading", { name: "Delete backup" })).toBeVisible();
    await confirm.getByRole("button", { name: "Delete backup" }).click();

    await expect(page.getByText(/Backup backup-\d+ deleted/)).toBeVisible({ timeout: 5_000 });
    await expect(page.getByText("No backups yet.", { exact: false })).toBeVisible();
  });

  test("a create error shows the error toast", async ({ page }) => {
    await navigateToBackups(page);
    await injectError(page, "BackupBinding.Create", "backup create failed: destination unreachable");

    await createBackup(page, "/bad/destination");
    await expect(page.getByText("backup create failed: destination unreachable.")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "BackupBinding.Create");
  });

  test("the sheet shows the full detail from backups.get", async ({ page }) => {
    await navigateToBackups(page);
    await createAndOpen(page, "/var/backups/qrdb/b-get");

    const detail = page.getByTestId("backup-detail");
    await expect(detail.getByText("/var/backups/qrdb/b-get")).toBeVisible({ timeout: 5_000 });
    await expect(detail.getByText("Destination")).toBeVisible();
    await expect(detail.getByText("Compression")).toBeVisible();
    await expect(detail.getByText("Encryption")).toBeVisible();
    await expect(detail.getByText(/^deadbeef\d+$/)).toBeVisible();
    await expect(page.getByTestId("backup-detail-error")).toHaveCount(0);
  });

  test("a backups.get error shows in the sheet", async ({ page }) => {
    await navigateToBackups(page);
    await createBackup(page, "/var/backups/qrdb/b-get-err");
    await expect(page.getByText(/Backup backup-\d+ created/)).toBeVisible({ timeout: 5_000 });

    await injectError(page, "BackupBinding.Get", "backup get failed: manifest unreadable");
    await page.getByTestId("backups-table").locator("tbody tr").first().click();
    await expect(page.getByTestId("backup-detail-error")).toContainText("backup get failed: manifest unreadable", {
      timeout: 5_000,
    });
    await clearError(page, "BackupBinding.Get");
  });

  test("a list error shows on the page and as a toast", async ({ page }) => {
    await navigateToBackups(page);
    await injectError(page, "BackupBinding.List", "backup list unavailable");

    await page.getByTestId("backups-refresh").click();
    await expect(page.getByTestId("backups-error")).toContainText("backup list unavailable", { timeout: 5_000 });
    await expect(page.getByText("backup list unavailable.", { exact: true })).toBeVisible();
    await clearError(page, "BackupBinding.List");
  });

  test("closing the create sheet creates nothing", async ({ page }) => {
    await navigateToBackups(page);
    await page.getByTestId("backups-create").click();
    await page.getByTestId("backup-create-sheet-close").click();

    await expect(page).not.toHaveURL(/sheet=/);
    await expect(page.getByText("No backups yet.", { exact: false })).toBeVisible();
  });
});
