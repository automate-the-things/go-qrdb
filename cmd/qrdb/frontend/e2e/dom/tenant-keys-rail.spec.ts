/**
 * A role holding only the tenant keyring permissions against a live daemon
 * (#2054).
 *
 * The fixture boots an auth-enabled daemon with a --dek-key-dir, provisions
 * tenant "acme" and its admin, and has the admin invite a user whose one role
 * holds dek:status and dek:rotate and nothing else; the Vite proxy presents
 * that user's certificate. Such a caller administers nothing (the keyring
 * status answering it must not make it an admin, so no admin view is
 * offered), but it runs its own tenant's keyring, so the rail keeps the
 * Tenant keys page and the page rotates the key.
 */
import { randomBytes } from "node:crypto";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { test, expect } from "@playwright/test";
import { startDaemon, stopDaemon, daemonRequest, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 30_000;
const TENANT = "acme";
/** Every admin view the rail lists on a standalone web server. */
const ADMIN_LABELS = [
  "Home", "Seal Manager", "Tenants", "Users", "Roles", "Volume Pools", "Certificates",
  "Credentials", "Databases", "Backups", "Audit Log", "Settings",
];

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  test.setTimeout(120_000);
  daemon = await startDaemon({
    seal: "none-committed",
    dekKeyDir: true,
    tenantUser: { tenant: TENANT, permissions: ["dek:status", "dek:rotate"] },
  });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

test("a dek-only role keeps Tenant keys and no admin view", async ({ page }) => {
  test.setTimeout(120_000);
  const d = daemon!;

  // The server refuses this caller every admin read route but the keyring's.
  for (const path of ["/admin/topology", "/v1/tenants/list", "/roles/list"]) {
    const r = await daemonRequest(d.adminUrl, "GET", path, undefined, d.tenantUser);
    expect(r.status, `${path}: ${r.text}`).toBe(403);
  }
  const st = await daemonRequest(d.adminUrl, "GET", "/v1/dek/status", undefined, d.tenantUser);
  expect(st.status, st.text).toBe(200);
  const keyTenant = (st.json as { tenant_id?: string } | null)?.tenant_id ?? "";
  expect(keyTenant, st.text).not.toBe("");

  await page.goto(UI_BASE_URL);
  const aside = page.locator("aside");
  const tenantKeys = aside.locator('button[title="Tenant keys"]');
  await expect(tenantKeys).toBeVisible({ timeout: LOAD_TIMEOUT });
  // The keyring grant makes it no admin: no admin group and none of its views.
  await expect(aside.getByRole("group", { name: "Access", exact: true })).toHaveCount(0);
  for (const label of ADMIN_LABELS) {
    await expect(aside.locator(`button[title="${label}"]`), label).toHaveCount(0);
  }

  // The page it keeps works: it reads the keyring and rotates the key.
  await tenantKeys.click();
  await expect(page.getByTestId("tenant-keys-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-keys-tenant")).toHaveText(keyTenant, { timeout: LOAD_TIMEOUT });
  writeFileSync(join(d.dekKeyDir!, keyTenant), randomBytes(32), { mode: 0o600 });
  await page.getByTestId("tenant-keys-rotate").click();
  await expect(page.getByTestId("tenant-keys-current")).toHaveText("1", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-keys-state-1")).toContainText("current");
  await expect(page.getByTestId("tenant-keys-action-error")).toHaveCount(0);
});
