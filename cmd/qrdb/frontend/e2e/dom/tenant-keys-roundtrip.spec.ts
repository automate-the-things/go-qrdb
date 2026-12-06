// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant keys (#/keys/tenant) against a real qrdbd: the caller tenant's DEK
 * keyring starts empty, Rotate creates version 1, a ciphertext sealed under
 * it is rewrapped to version 2 through the form, and version 1 is retired
 * through the confirm dialog. A daemon without --dek-key-dir refuses Rotate
 * with the 501 fix text.
 */
import { randomBytes } from "crypto";
import { writeFileSync } from "fs";
import { join } from "path";
import { test, expect, type Page } from "@playwright/test";
import { daemonRequest, startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

let daemon: DomDaemon | null = null;

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

async function openTenantKeys(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  const nav = page.getByRole("button", { name: "Tenant keys", exact: true });
  await expect(nav).toBeVisible({ timeout: 20_000 });
  await nav.click();
  await expect(page.getByTestId("tenant-keys-page")).toBeVisible();
}

test("tenant keys: rotate, rewrap, retire round-trip (UI ↔ live daemon)", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));
  daemon = await startDaemon({ seal: "none", dekKeyDir: true });

  await openTenantKeys(page);
  await expect(page.getByTestId("tenant-keys-empty")).toBeVisible();
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("none");

  // The software key-wrap provider reads the tenant's key from a file named after it.
  const st = await daemonRequest(daemon.adminUrl, "GET", "/v1/dek/status");
  expect(st.status, st.text).toBe(200);
  const tenantId = (st.json as { tenant_id: string }).tenant_id;
  await expect(page.getByTestId("tenant-keys-tenant")).toHaveText(tenantId);
  writeFileSync(join(daemon.dekKeyDir!, tenantId), randomBytes(32), { mode: 0o600 });

  await page.getByTestId("tenant-keys-rotate").click();
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("1");
  await expect(page.getByTestId("tenant-keys-state-1")).toContainText("current");
  await expect(page.getByTestId("tenant-keys-retire-1")).toHaveCount(0);

  const aad = Buffer.from("acme/db/password/v3").toString("base64");
  const enc = await daemonRequest(daemon.adminUrl, "POST", "/v1/dek/encrypt", {
    plaintext: Buffer.from("s3cret").toString("base64"),
    aad,
  });
  expect(enc.status, enc.text).toBe(200);
  const sealed = enc.json as { ciphertext: string; version: number };
  expect(sealed.version).toBe(1);

  await page.getByTestId("tenant-keys-rotate").click();
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("2");
  await expect(page.getByTestId("tenant-keys-state-1")).toContainText("active");
  await expect(page.getByTestId("tenant-keys-state-2")).toContainText("current");

  await page.getByTestId("tenant-keys-rewrap-ciphertext").fill(sealed.ciphertext);
  await page.getByTestId("tenant-keys-rewrap-aad").fill(aad);
  await page.getByTestId("tenant-keys-rewrap-submit").click();
  await expect(page.getByTestId("tenant-keys-rewrap-versions")).toHaveText("1 → 2");
  const rewrapped = (await page.getByTestId("tenant-keys-rewrap-output").textContent())?.trim() ?? "";
  expect(rewrapped).not.toBe("");
  expect(rewrapped).not.toBe(sealed.ciphertext);

  await page.getByTestId("tenant-keys-retire-1").click();
  await expect(page.getByTestId("tenant-keys-retire-confirm")).toContainText("can never be read again");
  await page.getByTestId("tenant-keys-retire-confirm-confirm").click();
  await expect(page.getByTestId("tenant-keys-state-1")).toContainText("retired");
  await expect(page.getByTestId("tenant-keys-retire-1")).toHaveCount(0);

  // Rewrapping the old ciphertext after version 1 is retired is refused.
  await page.getByTestId("tenant-keys-rewrap-submit").click();
  await expect(page.getByRole("alert").filter({ hasText: /key version 1 is retired\. Its version's key is destroyed/ }).first()).toBeVisible();
  await expect(page.getByRole("alert").filter({ hasText: "transport:" })).toHaveCount(0);

  // The rewrapped ciphertext still opens under version 2.
  const dec = await daemonRequest(daemon.adminUrl, "POST", "/v1/dek/decrypt", { ciphertext: rewrapped, aad });
  expect(dec.status, dec.text).toBe(200);
  expect(Buffer.from((dec.json as { plaintext: string }).plaintext, "base64").toString()).toBe("s3cret");

  expect(errors).toEqual([]);
});

test("tenant keys: a daemon without --dek-key-dir refuses Rotate with the fix", async ({ page }) => {
  daemon = await startDaemon({ seal: "none" });
  await openTenantKeys(page);
  await expect(page.getByTestId("tenant-keys-empty")).toBeVisible();
  await page.getByTestId("tenant-keys-rotate").click();
  await expect(page.getByTestId("tenant-keys-action-error")).toContainText("--dek-key-dir");
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("none");
});
