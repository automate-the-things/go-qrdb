// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// DOM tier, row 1881 on a standalone node (ruling 1350: every feature works
// standalone and on raft): the Operations tab of the Batch page shows the
// revision the batch committed at, through RestClient against a real
// `qrdbd --mode standalone`, and it equals the mod_revision the server
// reports for the batch's keys. The raft half is in batch-roundtrip.spec.ts.

import { test, expect, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const DATABASE = "system";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none", mode: "standalone" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

async function openBatch(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText(DATABASE, { exact: true }).first().click();
  await page.getByRole("tab", { name: "Batch", exact: true }).or(
    page.getByRole("button", { name: "Batch", exact: true }),
  ).first().click();
  await expect(page.getByRole("heading", { name: "Batch", exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

async function addPut(page: Page, key: string, value: string): Promise<void> {
  await page.getByRole("button", { name: "Add operation" }).click();
  await page.getByTestId("batch-op-type").last().selectOption({ label: "put" });
  await page.getByPlaceholder("Key", { exact: true }).last().fill(key);
  await page.getByPlaceholder("Value", { exact: true }).last().fill(value);
}

async function serverModRevision(page: Page, key: string): Promise<number> {
  const resp = await page.request.get(`${daemon!.adminUrl}/kv/${encodeURIComponent(key)}?revision=true`, {
    headers: { "X-QRDB-Database": DATABASE },
    ignoreHTTPSErrors: true,
  });
  expect(resp.ok(), `GET ${key}?revision=true: HTTP ${String(resp.status())}`).toBe(true);
  const body = (await resp.json()) as { mod_revision?: number };
  expect(typeof body.mod_revision, `GET ${key}?revision=true answers mod_revision`).toBe("number");
  return body.mod_revision!;
}

async function shownRevision(page: Page): Promise<number> {
  const value = page.getByTestId("batch-revision-value");
  await expect(value).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("batch-revision")).toContainText("Committed at revision");
  const text = (await value.textContent()) ?? "";
  expect(text).toMatch(/^[1-9][0-9]*$/);
  return Number(text);
}

test("the committed revision is shown on a standalone node", async ({ page }) => {
  await openBatch(page);
  await addPut(page, "batch/sa-a", "alpha");
  await addPut(page, "batch/sa-b", "bravo");
  await page.getByRole("button", { name: "Execute batch" }).click();
  await expect(page.getByText("Batch executed successfully.").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  const first = await shownRevision(page);
  expect(first).toBe(await serverModRevision(page, "batch/sa-a"));
  expect(first).toBe(await serverModRevision(page, "batch/sa-b"));

  await page.getByRole("button", { name: "Reset" }).click();
  await addPut(page, "batch/sa-c", "charlie");
  await page.getByRole("button", { name: "Execute batch" }).click();
  await expect(page.getByTestId("batch-revision-value")).not.toHaveText(String(first), { timeout: LOAD_TIMEOUT });
  const second = await shownRevision(page);
  expect(second).toBeGreaterThan(first);
  expect(second).toBe(await serverModRevision(page, "batch/sa-c"));
});
