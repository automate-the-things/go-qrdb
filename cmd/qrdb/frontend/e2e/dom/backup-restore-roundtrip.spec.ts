// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * backup-restore-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Verify and restore against a live daemon:
 *   - backups.verify: the Backups page's sheet checks a backup created
 *     through the UI and shows the server's verdict.
 *   - backups.restore: after keys are changed and deleted through /v1, a
 *     restore through the UI (validate first on) of the raft database's shard
 *     is refused before importing anything: the backup holds only the system
 *     shard, which serves a prefix tenant's raft database. The keys stay as
 *     changed.
 *   - a restore the server refuses (the backup was deleted) shows the
 *     server's own error in the UI.
 *
 * No positive round trip runs here: no shard this fixture can create
 * restores online. Shard 1 is refused ("online restore of shard 1 refused:
 * it hosts the system tenant"). A barrier tenant's databases are served from
 * that same system shard (docs/databases/architecture.md). A volume tenant's
 * shard runs on its own per-tenant host, outside the node's backup and its
 * shard restarter. Only a raft-isolated tenant's dedicated group runs on the
 * system host under the restarter, and the fixture creates no such tenant.
 */

import { test, expect, request as playwrightRequest, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

interface ApiResponse {
  status: number;
  text: string;
  json(): unknown;
}

/** Calls the daemon's REST API directly (self-signed TLS, auth off). */
async function api(
  path: string,
  init?: { method?: string; body?: string; database?: string },
): Promise<ApiResponse> {
  const ctx = await playwrightRequest.newContext({ ignoreHTTPSErrors: true });
  try {
    const resp = await ctx.fetch(`${daemon!.adminUrl}${path}`, {
      method: init?.method ?? "GET",
      headers: {
        "Content-Type": "application/json",
        ...(init?.database !== undefined ? { "X-QRDB-Database": init.database } : {}),
      },
      data: init?.body,
    });
    const text = await resp.text();
    return { status: resp.status(), text, json: () => JSON.parse(text) };
  } finally {
    await ctx.dispose();
  }
}

// A raft-backed database is issued its own shard ID. On a prefix tenant (the
// system tenant here) its data is still served from the system shard, which is
// never restored online (the server sends the operator to the offline boot
// flow), so the restore targets the database's issued shard.
const DB = "restoredb";

async function putKey(key: string, value: string, database?: string): Promise<void> {
  const resp = await api(`/kv/${encodeURIComponent(key)}`, { method: "PUT", body: value, database });
  expect(resp.status, resp.text).toBeLessThan(300);
}

async function getKey(key: string, database?: string): Promise<ApiResponse> {
  return api(`/kv/${encodeURIComponent(key)}`, { database });
}

async function deleteKey(key: string, database?: string): Promise<void> {
  const resp = await api(`/kv/${encodeURIComponent(key)}`, { method: "DELETE", database });
  expect(resp.status, resp.text).toBeLessThan(300);
}

/** Creates the raft database and returns the shard ID the server issued. */
async function createRaftDatabase(): Promise<number> {
  const resp = await api("/v1/databases", { method: "POST", body: JSON.stringify({ name: DB, backend: "raft" }) });
  expect(resp.status, resp.text).toBeLessThan(300);
  // The server issues the database its own shard ID and records it on the
  // database. No raft group runs under that ID on a prefix tenant (see DB
  // above), so GET /status, which lists the host's groups, never names it.
  const info = await api(`/v1/databases/${encodeURIComponent(DB)}`);
  expect(info.status, info.text).toBe(200);
  const shardId = (info.json() as { shardId?: number }).shardId;
  expect(shardId, info.text).toBeGreaterThan(1);
  return shardId!;
}

function toast(page: Page, text: string | RegExp) {
  return page.getByText(text);
}

/** Opens the restore sheet of the open backup and confirms the restore. */
async function confirmRestore(page: Page): Promise<void> {
  await page.getByTestId("backup-restore-submit").click();
  await page.getByTestId("backup-restore-confirm").getByRole("button", { name: "Restore backup" }).click();
}

/** Opens Backups, creates a plaintext backup through the UI and opens its sheet. */
async function createBackupInUi(page: Page): Promise<string> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Backups", { exact: true }).first().click();
  await expect(page.getByTestId("backups-create")).toBeVisible({ timeout: LOAD_TIMEOUT });

  const destination = `${daemon!.dataDir}/ui-backup-001`;
  await page.getByTestId("backups-create").click();
  const sheet = page.getByTestId("backup-create-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByLabel("Destination").fill(destination);
  await sheet.getByLabel("Encryption").selectOption("none");
  await page.getByTestId("backup-create-submit").click();
  const created = toast(page, /Backup (\S+) created/);
  await expect(created.first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  const id = /Backup (\S+) created/.exec((await created.first().textContent()) ?? "")![1];

  await page.getByTestId("backups-table").locator("tbody tr", { hasText: id }).first().click();
  await expect(
    page
      .getByTestId("backup-detail")
      .locator("div", { has: page.locator("dt", { hasText: /^Backup$/ }) })
      .locator("dd"),
  ).toHaveText(id, { timeout: LOAD_TIMEOUT });
  return id;
}

const ORIGINAL: Record<string, string> = {
  "restore/alpha": "one",
  "restore/beta": "two",
  "restore/gamma": "three",
};

test("verify checks a backup and a restore of a shard it lacks imports nothing", async ({ page }) => {
  // The server's own reads of the original keys are the baseline.
  const baseline: Record<string, string> = {};
  const shardId = await createRaftDatabase();
  for (const [k, v] of Object.entries(ORIGINAL)) await putKey(k, v, DB);
  for (const k of Object.keys(ORIGINAL)) {
    const got = await getKey(k, DB);
    expect(got.status, got.text).toBe(200);
    expect(got.text).toContain(ORIGINAL[k]);
    baseline[k] = got.text;
  }
  const id = await createBackupInUi(page);
  // The backup holds the host's one raft group, the system shard.
  const record = await api(`/v1/backups/${encodeURIComponent(id)}`);
  expect(record.status, record.text).toBe(200);
  expect((record.json() as { shard_count: number }).shard_count, record.text).toBe(1);

  // --- Verify through the UI. ---------------------------------------------
  await page.getByTestId("backup-verify").click();
  await expect(toast(page, `Backup ${id} verified`)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("backup-verify-result")).toContainText("Checksum verified.");
  const verified = await api(`/v1/backups/${encodeURIComponent(id)}/verify`, { method: "POST" });
  expect(verified.status, verified.text).toBe(200);
  expect((verified.json() as { valid: boolean }).valid).toBe(true);

  // --- Change one key and delete another through /v1. ---------------------
  await putKey("restore/alpha", "changed", DB);
  await deleteKey("restore/beta", DB);
  expect((await getKey("restore/alpha", DB)).text).not.toBe(baseline["restore/alpha"]);
  expect((await getKey("restore/beta", DB)).status).toBe(404);

  // --- Restore through the UI with validate-first on. ---------------------
  await page.getByTestId("backup-restore").click();
  const modal = page.getByTestId("backup-restore-sheet");
  await expect(modal).toBeVisible({ timeout: LOAD_TIMEOUT });
  const validate = modal.getByLabel("Validate the backup before restoring");
  await expect(validate).toBeChecked();
  const allowPlaintext = modal.getByLabel("Allow a plaintext backup");
  await expect(allowPlaintext).not.toBeChecked();

  // Without the plaintext opt-in the server refuses; the UI shows its error.
  const refusedResp = page.waitForResponse((r) => r.url().endsWith("/v1/backups/restore"));
  await confirmRestore(page);
  const refused = await refusedResp;
  expect(refused.status()).toBe(400);
  const refusal = (JSON.parse(await refused.text()) as { error: string }).error;
  expect(refusal).toContain("plaintext");
  await expect(toast(page, refusal.replace(/\.+$/, "")).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(modal).toBeVisible();
  expect((await getKey("restore/beta", DB)).status).toBe(404);

  // With the opt-in ticked the restore validates the backup first, and the
  // database's shard is not in it: on this prefix tenant the raft database is
  // served from the system shard (docs/databases/architecture.md), so the
  // server refuses before importing anything and the UI shows its error.
  // Once every raft database gets its own group (OD-1 A there), the backup
  // holds this shard and the restore must bring the original values back.
  await allowPlaintext.check();
  await modal.getByLabel("Target shards").fill(String(shardId));
  const restoreResp = page.waitForResponse((r) => r.url().endsWith("/v1/backups/restore"), { timeout: 90_000 });
  await confirmRestore(page);
  const rr = await restoreResp;
  const restoreText = await rr.text();
  expect(JSON.parse(rr.request().postData() ?? "{}")).toMatchObject({
    backup_id: id,
    validate_first: true,
    allow_plaintext: true,
    target_shards: [shardId],
  });
  expect(rr.status(), restoreText).toBe(400);
  const notInBackup = (JSON.parse(restoreText) as { error: string }).error;
  expect(notInBackup).toContain(`failed verification at shard ${shardId}, before importing any shard`);
  expect(notInBackup).toContain(`shard ${shardId} not found in backup ${id}`);
  await expect(toast(page, notInBackup.replace(/\.+$/, "")).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(modal).toBeVisible();

  // --- Nothing was imported: the changed and deleted keys stay so. ---------
  const alpha = await getKey("restore/alpha", DB);
  expect(alpha.status, alpha.text).toBe(200);
  expect(alpha.text).toContain("changed");
  expect((await getKey("restore/beta", DB)).status).toBe(404);
  expect((await getKey("restore/gamma", DB)).text).toBe(baseline["restore/gamma"]);
});

test("a restore the server refuses shows the server's error", async ({ page }) => {
  await putKey("restore/alpha", "one");
  const before = (await getKey("restore/alpha")).text;
  const id = await createBackupInUi(page);

  // Delete the backup behind the UI's back; the detail panel still shows it.
  expect((await api(`/v1/backups/${encodeURIComponent(id)}`, { method: "DELETE" })).status).toBeLessThan(300);
  const refused = await api("/v1/backups/restore", {
    method: "POST",
    body: JSON.stringify({ backup_id: id, validate_first: true }),
  });
  expect(refused.status, refused.text).toBeGreaterThanOrEqual(400);
  const serverError = String((refused.json() as { error?: string; message?: string }).error ??
    (refused.json() as { message?: string }).message);

  await page.getByTestId("backup-restore").click();
  const modal = page.getByTestId("backup-restore-sheet");
  await expect(modal).toBeVisible({ timeout: LOAD_TIMEOUT });
  await confirmRestore(page);
  await expect(toast(page, serverError.replace(/\.+$/, "")).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  // The sheet stays open so the operator can correct and retry.
  await expect(modal).toBeVisible();
  expect((await getKey("restore/alpha")).text).toBe(before);
});
