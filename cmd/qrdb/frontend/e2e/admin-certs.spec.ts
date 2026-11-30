// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The certificates page (desktop, Wails mock): the list, the issue, enroll
 * and export sheets, the detail sheet, and revoke, which always asks first.
 * The mock assigns serials from 1001.
 */

import { test, expect, injectError, clearError, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

function pemArmour(blockType: string, body: string): string {
  return `-----BEGIN ${blockType}-----\n${body}\n-----END ${blockType}-----`;
}

async function openCerts(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Certificates").click();
  await expect(page.getByRole("heading", { name: "Certificates", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

function toast(page: Page, text: string) {
  return page.locator('[role="alert"]').filter({ hasText: text }).last();
}

async function more(page: Page, item: string): Promise<void> {
  await page.getByTestId("certs-more").getByRole("button").first().click();
  await page.getByRole("menuitem", { name: item }).click();
}

async function issue(page: Page, username: string): Promise<void> {
  await page.getByTestId("certs-issue").click();
  const sheet = page.getByTestId("cert-issue-sheet");
  await sheet.getByTestId("cert-issue-username").fill(username);
  await page.getByTestId("cert-issue-submit").click();
  await expect(toast(page, `Issued a certificate for ${username}`)).toBeVisible({ timeout: 5_000 });
}

test.describe("Admin - Certificates", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("an empty list offers to issue the first certificate, with no page errors", async ({ page }) => {
    const pageErrors: string[] = [];
    page.on("pageerror", (err) => pageErrors.push(err.message));
    await openCerts(page);
    const empty = page.getByTestId("certs-empty");
    await expect(empty).toContainText("No certificates issued", { timeout: LOAD_TIMEOUT });
    expect(pageErrors).toHaveLength(0);
    await empty.getByRole("button", { name: "Issue certificate" }).click();
    await expect(page.getByTestId("cert-issue-sheet")).toBeVisible();
    await expect(page).toHaveURL(/sheet=issue/);
  });

  test("issue with a blank CSR generates the key here and lists the certificate", async ({ page }) => {
    await openCerts(page);
    await issue(page, "alice");
    await expect(page.getByTestId("cert-issued-pem")).not.toHaveValue("");
    await expect(page.getByTestId("cert-issued-key")).not.toHaveValue("");
    await page.getByTestId("cert-issue-done").click();
    await expect(page.getByTestId("cert-issue-sheet")).toHaveCount(0);
    await expect(page.getByTestId("certs-table").getByText("alice", { exact: true })).toBeVisible();
  });

  test("issue without a username says what to enter", async ({ page }) => {
    await openCerts(page);
    await page.getByTestId("certs-issue").click();
    await page.getByTestId("cert-issue-submit").click();
    await expect(page.getByTestId("cert-issue-sheet")).toContainText("Enter the username of an existing account.");
  });

  test("an issue error shows its message and keeps the form", async ({ page }) => {
    await openCerts(page);
    await injectError(page, "CertBinding.Issue", "certificate issuance failed");
    await page.getByTestId("certs-issue").click();
    await page.getByTestId("cert-issue-username").fill("eve");
    await page.getByTestId("cert-issue-submit").click();
    await expect(toast(page, "certificate issuance failed")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-issue-username")).toHaveValue("eve");
    await clearError(page, "CertBinding.Issue");
  });

  test("enroll binds a pasted certificate and closes the sheet", async ({ page }) => {
    await openCerts(page);
    await more(page, "Enroll certificate");
    await expect(page).toHaveURL(/sheet=enroll/);
    await page.getByTestId("cert-enroll-username").fill("bob");
    await page.getByTestId("cert-enroll-pem").fill(pemArmour("CERTIFICATE", "MIIBbob"));
    await page.getByTestId("cert-enroll-submit").click();
    await expect(toast(page, "Enrolled a certificate for bob")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-enroll-sheet")).toHaveCount(0);
  });

  test("enroll without a certificate says what to paste", async ({ page }) => {
    await openCerts(page);
    await more(page, "Enroll certificate");
    await page.getByTestId("cert-enroll-username").fill("bob");
    await page.getByTestId("cert-enroll-submit").click();
    await expect(page.getByTestId("cert-enroll-sheet")).toContainText("Paste the certificate PEM, leaf first.");
  });

  test("an enroll error shows its message", async ({ page }) => {
    await openCerts(page);
    await injectError(page, "CertBinding.Enroll", "certificate enrollment failed");
    await more(page, "Enroll certificate");
    await page.getByTestId("cert-enroll-username").fill("bob");
    await page.getByTestId("cert-enroll-pem").fill(pemArmour("CERTIFICATE", "MIIBbob"));
    await page.getByTestId("cert-enroll-submit").click();
    await expect(toast(page, "certificate enrollment failed")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-enroll-sheet")).toBeVisible();
    await clearError(page, "CertBinding.Enroll");
  });

  test("the detail sheet shows the record and revoke asks first", async ({ page }) => {
    await openCerts(page);
    await issue(page, "hank");
    await page.getByTestId("cert-issue-done").click();
    await page.getByTestId("certs-table").getByText("hank", { exact: true }).click();
    await expect(page).toHaveURL(/sheet=1001/);
    const detail = page.getByTestId("cert-detail");
    await expect(detail).toContainText("1001");
    await expect(detail).toContainText("hank");
    await expect(detail).toContainText("Active");

    await page.getByTestId("cert-revoke").click();
    const confirm = page.getByTestId("cert-revoke-confirm");
    await expect(confirm).toContainText("Revoke certificate 1001 of hank");
    await confirm.getByRole("button", { name: "Cancel" }).click();
    await expect(page.getByTestId("cert-detail")).toBeVisible();

    await page.getByTestId("cert-revoke").click();
    await confirm.getByRole("button", { name: "Revoke" }).click();
    await expect(toast(page, "Revoked certificate 1001")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-sheet")).toHaveCount(0);
  });

  test("revoke by serial asks first, then revokes", async ({ page }) => {
    await openCerts(page);
    await issue(page, "carol");
    await page.getByTestId("cert-issue-done").click();
    await more(page, "Revoke by serial");
    await page.getByTestId("cert-revoke-submit").click();
    await expect(page.getByTestId("cert-revoke-sheet")).toContainText("Enter the serial of the certificate to revoke.");
    await page.getByTestId("cert-revoke-serial").fill("1001");
    await page.getByTestId("cert-revoke-submit").click();
    const confirm = page.getByTestId("cert-revoke-confirm");
    await expect(confirm).toContainText("Revoke certificate 1001.");
    await confirm.getByRole("button", { name: "Revoke" }).click();
    await expect(toast(page, "Revoked certificate 1001")).toBeVisible({ timeout: 5_000 });
  });

  test("a revoke error keeps the dialog open and shows its message", async ({ page }) => {
    await openCerts(page);
    await issue(page, "dave");
    await page.getByTestId("cert-issue-done").click();
    await injectError(page, "CertBinding.Revoke", "revocation failed");
    await page.getByTestId("certs-table").getByText("dave", { exact: true }).click();
    await page.getByTestId("cert-revoke").click();
    const confirm = page.getByTestId("cert-revoke-confirm");
    await confirm.getByRole("button", { name: "Revoke" }).click();
    await expect(toast(page, "revocation failed")).toBeVisible({ timeout: 5_000 });
    await expect(confirm).toBeVisible();
    await clearError(page, "CertBinding.Revoke");
  });

  test("export PKCS#12 shows the bundle", async ({ page }) => {
    await openCerts(page);
    await more(page, "Export PKCS#12");
    await expect(page).toHaveURL(/sheet=export/);
    await page.getByTestId("cert-export-pem").fill(pemArmour("CERTIFICATE", "MIIBexport"));
    await page.getByTestId("cert-export-key").fill(pemArmour("PRIVATE KEY", "MIIEexport"));
    await page.getByTestId("cert-export-passphrase").fill("s3cret");
    await page.getByTestId("cert-export-submit").click();
    await expect(toast(page, "Exported PKCS#12")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-exported-p12")).not.toHaveValue("");
  });

  test("export names each missing field", async ({ page }) => {
    await openCerts(page);
    await more(page, "Export PKCS#12");
    await page.getByTestId("cert-export-submit").click();
    const sheet = page.getByTestId("cert-export-sheet");
    await expect(sheet).toContainText("Paste the certificate PEM.");
    await expect(sheet).toContainText("Paste the private key PEM.");
    await expect(sheet).toContainText("Enter a passphrase to protect the file.");
  });

  test("an export error shows its message", async ({ page }) => {
    await openCerts(page);
    await injectError(page, "CertBinding.Export", "export failed");
    await more(page, "Export PKCS#12");
    await page.getByTestId("cert-export-pem").fill(pemArmour("CERTIFICATE", "MIIBexport"));
    await page.getByTestId("cert-export-key").fill(pemArmour("PRIVATE KEY", "MIIEexport"));
    await page.getByTestId("cert-export-passphrase").fill("s3cret");
    await page.getByTestId("cert-export-submit").click();
    await expect(toast(page, "export failed")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "CertBinding.Export");
  });
});
