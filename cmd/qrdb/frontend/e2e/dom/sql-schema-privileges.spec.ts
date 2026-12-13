// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * sql-schema-privileges.spec.ts (real-backend DOM tier)
 *
 * The SQL tab's Schema and Privileges sections against a live daemon. qrdb
 * serves no schema or privilege route: both sections run SHOW FULL TABLES,
 * SHOW COLUMNS, SHOW INDEX, SHOW GRANTS, GRANT and REVOKE through the SQL
 * query path. The privilege catalog needs an MVCC-backed shard, so the
 * daemon runs raft.sm_type mvcc, with a user database "shop".
 */

import { test, expect, request, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none", sm: "mvcc" });
  const api = await request.newContext({ baseURL: daemon.adminUrl, ignoreHTTPSErrors: true });
  const created = await api.post("/v1/databases", { data: { name: "shop" } });
  expect(created.status()).toBe(201);
  await api.dispose();
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Opens shop, enables MySQL in Settings, and opens the SQL Browser tab. */
async function openSQL(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("shop", { exact: true }).first().click();
  const tools = page.getByRole("tablist", { name: "Database tools" });
  await tools.getByText("Settings", { exact: true }).click();
  // MySQL is a role="switch" button (as in sql-browser-roundtrip.spec.ts).
  // Each test opens the tab, so enable it only when it is still off: a
  // second click would turn it off again.
  const mysql = page.getByTestId("db-protocols").getByRole("switch", { name: "MySQL" });
  await expect(mysql).toBeVisible({ timeout: LOAD_TIMEOUT });
  if ((await mysql.getAttribute("aria-checked")) !== "true") {
    await mysql.click();
    await expect(page.getByText(/MySQL enabled/i).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  }
  await expect(mysql).toHaveAttribute("aria-checked", "true");
  await tools.getByText("SQL Browser").click();
  await expect(page.getByRole("tablist", { name: "SQL sections" })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test("Schema lists the tables and describes a picked table's columns and indexes", async ({ page }) => {
  await openSQL(page);
  await page.getByRole("tablist", { name: "SQL sections" }).getByRole("tab", { name: "Schema" }).click();

  const tables = page.getByTestId("sql-schema-tables");
  await expect(tables.getByText("kv", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(tables.getByText("bridge_users", { exact: true })).toBeVisible();

  await tables.getByText("kv", { exact: true }).click();
  const columns = page.getByTestId("sql-schema-columns");
  await expect(columns.getByText("varchar(65535)")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(columns.getByText("value", { exact: true })).toBeVisible();
  await expect(page.getByText("This table has no indexes.")).toBeVisible();
});

test("Privileges grants, shows and revokes an account's grant, each after a confirm", async ({ page }) => {
  await openSQL(page);
  await page.getByRole("tablist", { name: "SQL sections" }).getByRole("tab", { name: "Privileges" }).click();

  const form = page.getByTestId("sql-grant-form");
  await form.getByRole("textbox", { name: "Account" }).fill("alice");

  // An incomplete request says what is missing and sends nothing.
  await form.getByRole("button", { name: "Grant" }).click();
  await expect(page.getByTestId("sql-grant-error")).toHaveText("Pick at least one privilege.");

  await form.getByLabel("SELECT", { exact: true }).check();
  await form.getByLabel("Table", { exact: true }).selectOption("kv");

  // A blank column entry is refused, never dropped: dropping it would widen
  // the column grant to the whole table.
  const columnsInput = form.getByRole("textbox", { name: "Columns" });
  for (const blank of [",", " , ", "value,"]) {
    await columnsInput.fill(blank);
    await form.getByRole("button", { name: "Grant" }).click();
    await expect(page.getByTestId("sql-grant-error")).toHaveText(/Columns has an empty entry/);
    await expect(page.getByTestId("sql-grant-confirm")).toBeHidden();
  }
  await columnsInput.fill("");
  await form.getByRole("button", { name: "Grant" }).click();

  // The first grant arms default-deny for good: the confirm says so, and that
  // REVOKE does not undo it.
  const grantConfirm = page.getByTestId("sql-grant-confirm");
  await expect(grantConfirm.getByText(/default-deny/)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(grantConfirm.getByText(/This change is permanent: REVOKE does not undo it/)).toBeVisible();
  await grantConfirm.getByRole("button", { name: "Grant" }).click();
  await expect(page.getByText("Granted SELECT to alice").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

  const grants = page.getByTestId("sql-grants");
  const line = "GRANT SELECT ON `shop`.`kv` TO `alice`@`%`";
  await expect(grants.getByText(line, { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

  await grants.getByRole("button", { name: "Revoke" }).click();
  const revokeConfirm = page.getByTestId("sql-revoke-confirm");
  await expect(revokeConfirm.getByText(/REVOKE SELECT ON `shop`.`kv` FROM `alice`@`%`/)).toBeVisible();
  await revokeConfirm.getByRole("button", { name: "Revoke" }).click();
  await expect(page.getByText(/^Revoked: REVOKE SELECT/).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(grants.getByText(line, { exact: true })).toHaveCount(0, { timeout: LOAD_TIMEOUT });
});
