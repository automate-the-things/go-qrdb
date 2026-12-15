// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * tenant-create-sheet-roundtrip.spec.ts (real-backend DOM tier, row 1793)
 *
 * Access > Tenants creates a tenant through its Create Tenant sheet against a
 * live qrdbd:
 *   1. the sheet opens at `?sheet=create-tenant` and takes the first admin's
 *      CSR (its key is made and removed in this test's temp dir: no private
 *      key enters the web UI);
 *   2. the admin's certificate is shown once, with a Download that saves the
 *      certificate and nothing else;
 *   3. Done closes the sheet and clears `?sheet`; the tenant lists, with its
 *      own row in the Encryption barriers section; reopening the sheet shows
 *      an empty form, not the certificate.
 */

import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, expect, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  waitForHealthy,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const TENANT_ID = "sheetco";
const TENANT_NAME = "Sheet Co";
const ADMIN = "sheetco-admin";

/** Waits for a toast; on a miss, names the error toasts on screen. */
async function expectToast(page: Page, text: string): Promise<void> {
  try {
    await expect(page.getByText(text).last()).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const errors = await page.locator(".toast .alert-error").allInnerTexts();
    throw new Error(`expected toast "${text}"; error toasts: ${JSON.stringify(errors)}\n${err}`, {
      cause: err,
    });
  }
}

/**
 * Returns the PEM of a fresh EC P-256 CSR for `cn`, made with openssl in a
 * temp dir that is removed before returning: the key is never kept.
 */
function generateCSR(cn: string): string {
  const dir = mkdtempSync(join(tmpdir(), "qrdb-csr-"));
  try {
    const keyPath = join(dir, "key.pem");
    const csrPath = join(dir, "csr.pem");
    execFileSync("openssl", [
      "ecparam",
      "-name",
      "prime256v1",
      "-genkey",
      "-noout",
      "-out",
      keyPath,
    ]);
    execFileSync("openssl", [
      "req",
      "-new",
      "-key",
      keyPath,
      "-out",
      csrPath,
      "-subj",
      `/CN=${cn}`,
    ]);
    return readFileSync(csrPath, "utf8").trim();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** Runs the first-boot ceremony ("qrdb init") so the barrier's cert provider can issue. */
async function runFirstBoot(d: DomDaemon): Promise<void> {
  const https = await import("https");
  await new Promise<void>((resolve, reject) => {
    const body = JSON.stringify({
      so_pin: "dom-tenant-so-pin",
      user_pin: "dom-tenant-user-pin",
      admin_generate: true,
    });
    const req = https.default.request(
      `${d.adminUrl}/v1/ceremony/initialize`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk: string) => (text += chunk));
        res.on("end", () => {
          if (res.statusCode && res.statusCode < 300) resolve();
          else reject(new Error(`ceremony initialize returned ${res.statusCode}: ${text}`));
        });
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  // The first admin's certificate is issued by the barrier's cert provider:
  // boot a committed, unencrypted barrier and run the first-boot ceremony.
  daemon = await startDaemon({ seal: "none-committed" });
  await runFirstBoot(daemon);
  await waitForHealthy(daemon);
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

test("the Create Tenant sheet creates a tenant, shows its admin certificate once, and lists it", async ({
  page,
}) => {
  expect(daemon).not.toBeNull();

  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Tenants", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create Tenant" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  // --- 1. The sheet opens by URL and takes the admin's CSR ------------------
  await page.getByRole("button", { name: "Create Tenant" }).click();
  await expect(page).toHaveURL(/[?&]sheet=create-tenant$/);
  const sheet = page.getByTestId("tenant-create-sheet");
  await expect(sheet.getByRole("heading", { name: "Create Tenant" })).toBeVisible();

  await sheet.locator("#tenant-id").fill(TENANT_ID);
  await sheet.locator("#tenant-name").fill(TENANT_NAME);
  await expect(sheet.getByTestId("create-tenant-isolation-select")).toHaveValue("prefix");
  await sheet.getByTestId("create-tenant-admin-username").fill(ADMIN);
  await sheet.getByTestId("create-tenant-admin-kind-csr").click();
  await sheet.getByTestId("create-tenant-admin-csr").fill(generateCSR(ADMIN));
  await sheet.getByTestId("create-tenant-submit").click();
  await expectToast(page, `Tenant "${TENANT_NAME}" created.`);

  // --- 2. The certificate shows once, with Download ------------------------
  const cert = sheet.getByTestId("create-tenant-admin-cert-result");
  await expect(cert).toHaveValue(/BEGIN CERTIFICATE/, { timeout: LOAD_TIMEOUT });
  await expect(cert).not.toHaveValue(/PRIVATE KEY/);

  const downloading = page.waitForEvent("download");
  await sheet.getByTestId("create-tenant-admin-cert-download").click();
  const download = await downloading;
  expect(download.suggestedFilename()).toBe(`${ADMIN}.crt`);
  const saved = readFileSync(await download.path(), "utf8");
  expect(saved).toContain("BEGIN CERTIFICATE");
  expect(saved).not.toContain("PRIVATE KEY");
  expect(saved.trim()).toBe((await cert.inputValue()).trim());

  // --- 3. Done closes the sheet; the tenant lists --------------------------
  await sheet.getByTestId("create-tenant-admin-result-done").click();
  await expect(sheet).toHaveCount(0);
  await expect(page).not.toHaveURL(/sheet=/);

  const main = page.locator("main");
  await expect(main.getByText(TENANT_NAME).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(main.getByTestId(`tenant-barrier-row-${TENANT_ID}`)).toBeVisible();

  // The certificate was shown once: reopening the sheet starts an empty form.
  await page.getByRole("button", { name: "Create Tenant" }).click();
  await expect(sheet).toBeVisible();
  await expect(sheet.getByTestId("create-tenant-admin-cert-result")).toHaveCount(0);
  await expect(sheet.locator("#tenant-id")).toHaveValue("");
});
