// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * backups-detail-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Detail reads against a live daemon:
 *   - backups.get: the Backups page's sheet shows the BackupInfo that
 *     GET /v1/backups/{id} returns for a backup created through the UI, and a
 *     delete through the panel removes it from the server's list.
 *   - collection.getDocument: CollectionView's Document Detail shows the body
 *     GET /v1/collections/{db}/{coll}/documents/{id} returns for a document
 *     inserted through the API.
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
async function api(path: string, init?: { method?: string; body?: string }): Promise<ApiResponse> {
  const ctx = await playwrightRequest.newContext({ ignoreHTTPSErrors: true });
  try {
    const resp = await ctx.fetch(`${daemon!.adminUrl}${path}`, {
      method: init?.method ?? "GET",
      headers: { "Content-Type": "application/json" },
      data: init?.body,
    });
    const text = await resp.text();
    return { status: resp.status(), text, json: () => JSON.parse(text) };
  } finally {
    await ctx.dispose();
  }
}

async function openHome(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Reads the value of one field of the backup sheet. */
function detailCell(page: Page, label: string) {
  return page
    .getByTestId("backup-detail")
    .locator("div", { has: page.locator("dt", { hasText: new RegExp(`^${label}$`) }) })
    .locator("dd");
}

test("backup detail shows the server's BackupInfo and delete removes it", async ({ page }) => {
  await openHome(page);
  await page.locator("aside").getByText("Backups", { exact: true }).first().click();
  await expect(page.getByTestId("backups-create")).toBeVisible({ timeout: LOAD_TIMEOUT });

  // --- Create a backup through the UI. ------------------------------------
  const destination = `${daemon!.dataDir}/ui-backup-001`;
  await page.getByTestId("backups-create").click();
  const sheet = page.getByTestId("backup-create-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByLabel("Destination").fill(destination);
  await sheet.getByLabel("Encryption").selectOption("none");
  await page.getByTestId("backup-create-submit").click();
  const created = page.getByText(/Backup (\S+) created/);
  await expect(created.first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  const id = /Backup (\S+) created/.exec((await created.first().textContent()) ?? "")![1];

  // --- Open its sheet; it must equal GET /v1/backups/{id}. ----------------
  await page.getByTestId("backups-table").locator("tbody tr", { hasText: id }).first().click();
  await expect(detailCell(page, "Backup")).toHaveText(id, { timeout: LOAD_TIMEOUT });
  const resp = await api(`/v1/backups/${encodeURIComponent(id)}`);
  expect(resp.status).toBe(200);
  const info = resp.json() as Record<string, unknown>;
  expect(info.id).toBe(id);
  await expect(detailCell(page, "Status")).toHaveText(String(info.status));
  await expect(detailCell(page, "Checksum")).toHaveText(String(info.checksum ?? ""));
  await expect(detailCell(page, "Destination")).toHaveText(String(info.destination));
  await expect(detailCell(page, "Compression")).toHaveText(String(info.compression));
  await expect(detailCell(page, "Encryption")).toHaveText(String(info.encryption));
  await expect(detailCell(page, "Shards")).toHaveText(String(info.shard_count ?? info.shardCount));

  // --- Delete it through the sheet; the server list no longer has it. -----
  await page.getByTestId("backup-delete").click();
  await page.getByTestId("backup-delete-confirm").getByRole("button", { name: "Delete backup" }).click();
  await expect(page.getByText(`Backup ${id} deleted`)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("backups-table").locator("tbody tr", { hasText: id })).toHaveCount(0, {
    timeout: LOAD_TIMEOUT,
  });
  const list = (await api("/v1/backups/list")).json() as { backups?: { id: string }[] };
  expect((list.backups ?? []).map((b) => b.id)).not.toContain(id);
  expect((await api(`/v1/backups/${encodeURIComponent(id)}`)).status).toBe(404);
});

test("document detail shows the body collection.getDocument returns", async ({ page }) => {
  // --- Create the collection and insert a document through the API. -------
  const db = "system";
  const create = await api("/v1/collections", {
    method: "POST",
    body: JSON.stringify({ database: db, name: "customers" }),
  });
  expect(create.status, create.text).toBeLessThan(300);
  const ins = await api(`/v1/collections/${db}/customers/documents`, {
    method: "POST",
    body: JSON.stringify({
      document: { name: "Ada Lovelace", email: "ada@example.com", tags: ["math", "engines"], born: 1815 },
    }),
  });
  expect(ins.status, ins.text).toBeLessThan(300);
  const docId = (ins.json() as { id: string }).id;
  const got = await api(`/v1/collections/${db}/customers/documents/${encodeURIComponent(docId)}`);
  expect(got.status).toBe(200);
  const stored = got.json() as { id: string; document: Record<string, unknown> };

  // --- Open the document in CollectionView. --------------------------------
  await openHome(page);
  await page.locator("aside").getByText(db, { exact: true }).first().click();
  await expect(page.getByRole("heading", { name: "Keys", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("tablist", { name: "Database tools" }).getByText("Collections", { exact: true }).click();
  await page.getByRole("button", { name: /customers/ }).first().click();
  await page.getByRole("tab", { name: "Documents" }).click();
  await page.locator("table tbody tr", { hasText: "Ada Lovelace" }).first().click();

  const body = page.getByTestId("document-detail-body");
  await expect(body).toBeVisible({ timeout: LOAD_TIMEOUT });
  expect(JSON.parse((await body.textContent()) ?? "")).toEqual(stored.document);
  await expect(page.getByRole("dialog", { name: "Document details" }).getByText(stored.id, { exact: true })).toBeVisible();
});
