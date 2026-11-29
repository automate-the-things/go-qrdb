// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * database-manager-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Drives the Server Admin → Databases view against a live qrdbd (seal
 * "none", auth off):
 *
 *   1. Create a database through the Create Database form.
 *   2. It appears in the list, and its detail view shows it.
 *   3. Detail → enable the MySQL wire protocol (database.updateProtocol).
 *   4. Drop the database.
 *
 * Every step is checked after a full page reload, so the state shown comes
 * from the daemon and not from the view's local state.
 */

import { test, expect, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";
import { walkDatabaseWizard } from "../fixtures/database-wizard-walk.ts";

const LOAD_TIMEOUT = 15_000;

const DB = "e2edbroundtrip";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Loads the app shell fresh from the daemon and opens Server Admin → Databases. */
async function openDatabases(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  // The sidebar has two "Databases" buttons: the connection tree's group and
  // the Server Admin → System entry, which comes last.
  await page.getByRole("button", { name: "Databases", exact: true }).last().click();
  await expect(page.locator("main").getByRole("button", { name: "Create database" }).first()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Expects the success toast; on a miss, reports the error toasts on screen. */
async function expectToast(page: Page, text: string): Promise<void> {
  try {
    await expect(page.getByText(text).last()).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const errors = await page.locator(".toast .alert-error").allInnerTexts();
    throw new Error(`expected toast "${text}"; error toasts: ${JSON.stringify(errors)}\n${err}`, { cause: err });
  }
}

/** Opens the database's detail view after a reload. */
async function openDatabase(page: Page): Promise<void> {
  await openDatabases(page);
  await page.getByRole("cell", { name: DB, exact: true }).first().click();
  await expect(page.getByTestId("database-info")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** The MySQL switch of the database page's SQL wire protocols section. */
function mysqlToggle(page: Page) {
  return page.getByTestId("database-sql-protocols").getByRole("switch", { name: "MySQL" });
}

test("database create, detail, protocol change, drop round-trip (UI ↔ live daemon)", async ({ page }) => {
  expect(daemon).not.toBeNull();

  // --- 1. Create ---------------------------------------------------------------
  await openDatabases(page);
  await walkDatabaseWizard(page, DB);
  await expect(page.getByTestId("database-wizard")).toHaveCount(0, { timeout: LOAD_TIMEOUT });

  // --- 2. Listed, and the detail shows it --------------------------------------
  await openDatabase(page);
  await expect(page.getByRole("heading", { name: DB, exact: true, level: 1 })).toBeVisible();
  await expect(page.getByTestId("database-protocols")).toContainText("MySQL off");
  await expect(mysqlToggle(page)).not.toBeChecked();

  // --- 3. Enable the MySQL wire protocol ---------------------------------------
  await mysqlToggle(page).click();
  await expectToast(page, "MySQL enabled");

  await openDatabase(page);
  await expect(page.getByTestId("database-protocols")).toContainText("MySQL on", { timeout: LOAD_TIMEOUT });
  await expect(mysqlToggle(page)).toBeChecked();

  // --- 4. Drop -----------------------------------------------------------------
  await page.getByTestId("database-drop").click();
  await page.getByTestId("database-drop-confirm-confirm").click();
  await expectToast(page, `Database "${DB}" dropped`);

  await openDatabases(page);
  // The list has loaded (the system database is always present) before the
  // absence check.
  await expect(page.getByRole("cell", { name: "system", exact: true }).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByRole("cell", { name: DB, exact: true })).toHaveCount(0);
});
