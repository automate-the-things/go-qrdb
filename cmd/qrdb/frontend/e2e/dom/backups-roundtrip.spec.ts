// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Real-backend roundtrip for the Backups admin the Backups page's sheet:
// create a backup through the create backup sheet against a live qrdbd,
// see it in the list, open its detail (served by backups.get), verify it,
// and delete it through the confirm modal. Restore is not driven: it
// overwrites the running daemon's own shard data, which the single-node
// fixture then serves to every later step.

import { join } from "node:path";
import { test, expect, type Page } from "@playwright/test";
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

async function openBackupsView(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Backups", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create backup" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

test("backup create + list + detail + verify + delete round-trip (UI ↔ live daemon)", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));

  await openBackupsView(page);
  await expect(page.getByText("No backups yet.", { exact: false })).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Create: a plaintext local backup (the fixture configures no key
  // directory, so an aes256 backup has no key file to resolve).
  const destination = join(daemon!.dataDir, "ui-backup-001");
  await page.getByRole("button", { name: "Create backup" }).click();
  const sheet = page.getByTestId("backup-create-sheet");
  await expect(sheet.getByRole("heading", { name: "Create backup" })).toBeVisible();
  await sheet.getByLabel("Destination").fill(destination);
  await sheet.getByLabel("Encryption").selectOption("none");
  await expect(sheet.getByText("This backup is written in plaintext.", { exact: false })).toBeVisible();
  await page.getByTestId("backup-create-submit").click();

  const created = page.getByText(/Backup \S+ created/).first();
  await expect(created).toBeVisible({ timeout: LOAD_TIMEOUT });
  const id = /Backup (\S+) created/.exec((await created.textContent()) ?? "")?.[1] ?? "";
  expect(id).not.toBe("");

  // List: the new backup is a row.
  const row = page.getByRole("row").filter({ hasText: id });
  await expect(row).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Detail: the sheet shows the server's record for this backup.
  await row.click();
  const detail = page.getByTestId("backup-detail");
  await expect(detail).toContainText(id);
  await expect(detail).toContainText(destination, { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("backup-detail-error")).toHaveCount(0);

  // Verify: the checksum round-trips.
  await page.getByTestId("backup-verify").click();
  await expect(page.getByText("Checksum verified.")).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Delete through the confirm dialog; the list is empty again.
  await page.getByTestId("backup-delete").click();
  const confirm = page.getByTestId("backup-delete-confirm");
  await confirm.getByRole("button", { name: "Delete backup" }).click();
  await expect(page.getByText(`Backup ${id} deleted`)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByRole("row").filter({ hasText: id })).toHaveCount(0);
  await expect(page).not.toHaveURL(/sheet=/);

  expect(errors).toEqual([]);
});
