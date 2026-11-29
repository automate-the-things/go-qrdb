// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import type { Page } from "@playwright/test";
import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

/** Navigate to the admin Credentials page. */
async function navigateToCredentials(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Dashboard")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Credentials", { exact: true }).click();
  await expect(page.getByTestId("credentials-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Fills the new-credential sheet (default method: store) and saves it. */
async function storeCredential(page: Page, name: string, value: string): Promise<void> {
  await page.getByTestId("new-credential-btn").click();
  await expect(page.getByTestId("new-credential-sheet")).toBeVisible();
  await page.getByTestId("new-credential-name").fill(name);
  await page.getByTestId("new-credential-value").fill(value);
  await page.getByTestId("new-credential-submit").click();
}

/** Stores a credential; the page then opens it in its sheet. */
async function storeAndOpen(page: Page, name: string, value: string): Promise<void> {
  await storeCredential(page, name, value);
  await expect(page.getByText(`Credential "${name}" stored`)).toBeVisible({ timeout: 5_000 });
  await expect(page.getByTestId("credential-sheet")).toBeVisible({ timeout: 5_000 });
}

/** Rotates the open credential to a new value. */
async function rotateTo(page: Page, value: string, grace = ""): Promise<void> {
  await page.getByTestId("credential-rotate").click();
  await page.getByTestId("credential-rotate-value").fill(value);
  if (grace !== "") await page.getByTestId("credential-rotate-grace").fill(grace);
  await page.getByTestId("credential-rotate-submit").click();
}

test.describe("Credentials page", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows the empty state when no credentials exist", async ({ page }) => {
    await navigateToCredentials(page);

    await expect(page.getByText("No credentials yet")).toBeVisible();
    await expect(page.getByTestId("credential-sheet")).toHaveCount(0);
  });

  test("shows the active strategy", async ({ page }) => {
    await navigateToCredentials(page);

    await expect(page.getByText("Strategy: manual")).toBeVisible();
  });

  test("store a new credential and see it in the list", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "db-password", "hunter2");
    await expect(page.getByTestId("credentials-table-row").filter({ hasText: "db-password" })).toBeVisible();
    await expect(page).toHaveURL(/sheet=credential/);
  });

  test("a credential row opens its sheet with the versions", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "api-key", "abc123");
    await page.getByTestId("credential-sheet-close").click();
    await expect(page.getByTestId("credential-sheet")).toHaveCount(0);

    await page.getByTestId("credentials-table-row").first().click();
    await expect(page.getByTestId("credential-sheet")).toBeVisible();
    await expect(page.getByTestId("credential-version-1")).toBeVisible({ timeout: 5_000 });
  });

  test("reveal shows the credential value", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "secret-1", "sekrit-value");
    await page.getByTestId("credential-reveal").click();

    await expect(page.getByTestId("credential-value")).toHaveText("sekrit-value", { timeout: 5_000 });
    await expect(page.getByTestId("credential-reveal")).toHaveText("Hide");
  });

  test("rotate updates the version and shows a success toast", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "rotatable", "v1-value");
    await rotateTo(page, "v2-value");

    await expect(page.getByText(/rotated from version 1 to 2/)).toBeVisible({ timeout: 5_000 });
  });

  test("reveal a past version via credentials.retrieveVersion", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "versioned", "first-secret");
    await rotateTo(page, "second-secret", "3600");
    await expect(page.getByText(/rotated from version 1 to 2/)).toBeVisible({ timeout: 5_000 });

    const v1 = page.getByTestId("credential-version-value-1");
    await expect(v1).toHaveText("•••••");
    await page.getByRole("button", { name: "Reveal version 1" }).click();
    await expect(v1).toHaveText("first-secret", { timeout: 5_000 });
    await expect(page.getByTestId("credential-version-value-2")).toHaveText("•••••");

    await page.getByRole("button", { name: "Reveal version 2" }).click();
    await expect(page.getByTestId("credential-version-value-2")).toHaveText("second-secret", { timeout: 5_000 });

    await page.getByRole("button", { name: "Hide version 1" }).click();
    await expect(v1).toHaveText("•••••");
  });

  test("error on credentials.retrieveVersion shows an error toast and keeps the value masked", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "versioned-err", "hidden-secret");
    await expect(page.getByTestId("credential-version-value-1")).toBeVisible({ timeout: 5_000 });

    await injectError(page, "CredentialBinding.RetrieveVersion", "retrieve version failed: sealed");
    await page.getByRole("button", { name: "Reveal version 1" }).click();

    await expect(page.getByText("retrieve version failed: sealed")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("credential-version-value-1")).toHaveText("•••••");

    await clearError(page, "CredentialBinding.RetrieveVersion");
  });

  test("remove expired versions reports the count", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "gc-target", "value");
    await page.getByTestId("credential-gc").click();

    await expect(page.getByText(/\d+ expired versions? removed from "gc-target"/)).toBeVisible({ timeout: 5_000 });
  });

  test("the desktop client says it cannot read the rotation policy", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "policy-target", "value");

    await expect(page.getByTestId("credential-policy")).toContainText("This client cannot read the rotation policy");
  });

  test("delete removes the credential from the list", async ({ page }) => {
    await navigateToCredentials(page);

    await storeAndOpen(page, "to-delete", "value");
    await page.getByTestId("credential-delete").click();
    const dialog = page.getByTestId("credential-delete-dialog");
    await expect(dialog.getByRole("heading", { name: "Delete credential" })).toBeVisible();
    await dialog.getByTestId("credential-delete-dialog-confirm").click();

    await expect(page.getByText('Credential "to-delete" deleted')).toBeVisible({ timeout: 5_000 });
    await expect(page.getByText("No credentials yet")).toBeVisible();
    await expect(page.getByTestId("credential-sheet")).toHaveCount(0);
  });

  test("submit method notifies via a distinct toast", async ({ page }) => {
    await navigateToCredentials(page);

    await page.getByTestId("new-credential-btn").click();
    await page.getByTestId("new-credential-method").getByRole("radio", { name: "Submit" }).click();
    await page.getByTestId("new-credential-name").fill("submitted-cred");
    await page.getByTestId("new-credential-value").fill("value");
    await page.getByTestId("new-credential-submit").click();

    await expect(page.getByText('Credential "submitted-cred" submitted')).toBeVisible({ timeout: 5_000 });
  });

  test("error on list shows an error toast", async ({ page }) => {
    await navigateToCredentials(page);

    await injectError(page, "CredentialBinding.List", "credential list unavailable");
    await page.getByTestId("credentials-refresh").click();

    await expect(page.getByText("credential list unavailable")).toBeVisible({ timeout: 5_000 });

    await clearError(page, "CredentialBinding.List");
  });

  test("error on store shows an error toast", async ({ page }) => {
    await navigateToCredentials(page);

    await injectError(page, "CredentialBinding.Store", "credential store failed: barrier sealed");

    await storeCredential(page, "will-fail", "value");

    await expect(page.getByText("credential store failed: barrier sealed")).toBeVisible({
      timeout: 5_000,
    });

    await clearError(page, "CredentialBinding.Store");
  });

  test("cancel on the new-credential sheet stores nothing", async ({ page }) => {
    await navigateToCredentials(page);

    await page.getByTestId("new-credential-btn").click();
    await expect(page.getByTestId("new-credential-sheet")).toBeVisible();
    await page.getByTestId("new-credential-sheet").getByRole("button", { name: "Cancel" }).click();

    await expect(page.getByTestId("new-credential-sheet")).toHaveCount(0);
    await expect(page.getByText("No credentials yet")).toBeVisible();
  });
});
