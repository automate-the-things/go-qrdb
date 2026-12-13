// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Desktop (Wails binding) coverage of the SQL tab's Schema and Privileges
 * sections (SPEC row 1883): the same panels the browser tier drives against a
 * live daemon (e2e/dom/sql-schema-privileges.spec.ts), here through
 * SQLBinding.Execute, whose mock answers SHOW FULL TABLES/COLUMNS/INDEX/GRANTS,
 * GRANT and REVOKE and logs every statement it is sent.
 */

import type { Page } from "@playwright/test";
import {
  test,
  expect,
  secondLaunchEmbeddedState,
  holdCall,
  heldCallCount,
  releaseCall,
  sqlStatements,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

const sqlState = {
  ...secondLaunchEmbeddedState,
  databases: [
    { name: "shop", backend: "pebble", status: "open", protocol: { mysql: true, postgresql: false } },
    { name: "depot", backend: "pebble", status: "open", protocol: { mysql: true, postgresql: false } },
  ],
};

const SHOP_LINE = "GRANT SELECT ON `shop`.`kv` TO `alice`@`%`";

/** Opens a database's SQL Browser on the given section. */
async function openSection(page: Page, db: string, section: "Schema" | "Privileges"): Promise<void> {
  await page.locator("aside").getByText(db, { exact: true }).first().click();
  await expect(page.locator(".breadcrumbs").getByText(db, { exact: false })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("tablist", { name: "Database tools" }).getByText("SQL Browser").click();
  await page.getByRole("tablist", { name: "SQL sections" }).getByRole("tab", { name: section }).click();
}

/** Privilege statements (GRANT/REVOKE) sent so far. */
async function privilegeStatements(page: Page): Promise<string[]> {
  return (await sqlStatements(page)).map((s) => s.query).filter((q) => /^(GRANT|REVOKE)\b/i.test(q));
}

test.describe("SQL schema and privileges (desktop)", () => {
  test.use({ mockState: sqlState });

  test.beforeEach(async ({ page }) => {
    await page.goto("/");
  });

  test("Schema lists the tables and describes a picked table", async ({ page }) => {
    await openSection(page, "shop", "Schema");

    const tables = page.getByTestId("sql-schema-tables");
    await expect(tables.getByText("kv", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await tables.getByText("kv", { exact: true }).click();

    const columns = page.getByTestId("sql-schema-columns");
    await expect(columns.getByText("varchar(65535)").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(columns.getByText("value", { exact: true })).toBeVisible();
    await expect(page.getByText("This table has no indexes.")).toBeVisible();

    const sent = (await sqlStatements(page)).map((s) => s.query);
    expect(sent).toContain("SHOW FULL TABLES FROM `shop`");
    expect(sent).toContain("SHOW COLUMNS FROM `kv` FROM `shop`");
  });

  test("Grant and Revoke send nothing when cancelled and refresh the grants when confirmed", async ({ page }) => {
    await openSection(page, "shop", "Privileges");

    const form = page.getByTestId("sql-grant-form");
    await form.getByRole("textbox", { name: "Account" }).fill("alice");
    await form.getByLabel("SELECT", { exact: true }).check();
    await form.getByLabel("Table", { exact: true }).selectOption("kv");

    // Cancelling the grant confirm sends no privilege statement.
    await form.getByRole("button", { name: "Grant" }).click();
    const grantConfirm = page.getByTestId("sql-grant-confirm");
    await expect(grantConfirm.getByText(/This change is permanent/)).toBeVisible({ timeout: LOAD_TIMEOUT });
    await grantConfirm.getByRole("button", { name: "Cancel" }).click();
    await expect(grantConfirm.getByText(/This change is permanent/)).toBeHidden();
    expect(await privilegeStatements(page)).toEqual([]);

    // Confirming sends exactly the previewed GRANT and refreshes the grants.
    await form.getByRole("button", { name: "Grant" }).click();
    await grantConfirm.getByRole("button", { name: "Grant" }).click();
    await expect(page.getByText("Granted SELECT to alice").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(await privilegeStatements(page)).toEqual(["GRANT SELECT ON `shop`.`kv` TO 'alice'@'%'"]);
    const grants = page.getByTestId("sql-grants");
    await expect(grants.getByText(SHOP_LINE, { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Cancelling the revoke confirm sends nothing and keeps the grant.
    await grants.getByRole("button", { name: "Revoke" }).click();
    const revokeConfirm = page.getByTestId("sql-revoke-confirm");
    await expect(revokeConfirm.getByText(/REVOKE SELECT ON `shop`.`kv` FROM `alice`@`%`/)).toBeVisible();
    await revokeConfirm.getByRole("button", { name: "Cancel" }).click();
    expect(await privilegeStatements(page)).toHaveLength(1);
    await expect(grants.getByText(SHOP_LINE, { exact: true })).toBeVisible();

    // Confirming revokes it and the refreshed list no longer shows it.
    await grants.getByRole("button", { name: "Revoke" }).click();
    await revokeConfirm.getByRole("button", { name: "Revoke" }).click();
    await expect(page.getByText(/^Revoked: REVOKE SELECT/).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect((await privilegeStatements(page))[1]).toBe("REVOKE SELECT ON `shop`.`kv` FROM `alice`@`%`");
    await expect(grants.getByText(SHOP_LINE, { exact: true })).toHaveCount(0, { timeout: LOAD_TIMEOUT });
  });

  test("the grant form sends the account name as entered, spaces included", async ({ page }) => {
    await openSection(page, "shop", "Privileges");

    // A stored account name may begin or end with spaces; trimming it would
    // grant to another account.
    const form = page.getByTestId("sql-grant-form");
    await form.getByRole("textbox", { name: "Account" }).fill(" alice ");
    await form.getByLabel("SELECT", { exact: true }).check();
    await form.getByLabel("Table", { exact: true }).selectOption("kv");
    await form.getByRole("button", { name: "Grant" }).click();
    await page.getByTestId("sql-grant-confirm").getByRole("button", { name: "Grant" }).click();
    await expect.poll(() => privilegeStatements(page), { timeout: LOAD_TIMEOUT }).toEqual([
      "GRANT SELECT ON `shop`.`kv` TO ' alice '@'%'",
    ]);

    // A blank entry is still refused.
    await form.getByRole("textbox", { name: "Account" }).fill("   ");
    await form.getByRole("button", { name: "Grant" }).click();
    await expect(page.getByTestId("sql-grant-error")).toHaveText("Enter the account to grant to.");
    expect(await privilegeStatements(page)).toHaveLength(1);
  });

  test("GRANT OPTION is offered at database scope only and the confirm states its database-wide authority", async ({ page }) => {
    await openSection(page, "shop", "Privileges");

    const form = page.getByTestId("sql-grant-form");
    const option = form.getByTestId("sql-grant-option");
    await form.getByRole("textbox", { name: "Account" }).fill("alice");
    await form.getByLabel("SELECT", { exact: true }).check();

    // At table scope the box is disabled: GRANT OPTION is database-wide.
    await form.getByLabel("Table", { exact: true }).selectOption("kv");
    await expect(option).toBeDisabled();
    await expect(form.getByText(/GRANT OPTION is database-wide: pick "Every table in shop" to grant it/)).toBeVisible();

    // At database scope the confirm says what the option confers.
    await form.getByLabel("Table", { exact: true }).selectOption("");
    await expect(option).toBeEnabled();
    await option.check();
    await expect(form.getByText(/may grant and revoke any privilege on shop, for any account/)).toBeVisible();
    await form.getByRole("button", { name: "Grant" }).click();
    const confirm = page.getByTestId("sql-grant-confirm");
    await expect(confirm.getByText(/WITH GRANT OPTION lets the account grant and revoke any privilege on shop, for any account/)).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await confirm.getByRole("button", { name: "Grant" }).click();
    await expect.poll(() => privilegeStatements(page), { timeout: LOAD_TIMEOUT }).toEqual([
      "GRANT SELECT ON `shop`.* TO 'alice'@'%' WITH GRANT OPTION",
    ]);
  });

  test("a grant lookup older than the refresh after a revoke never puts the revoked grant back", async ({ page }) => {
    await page.evaluate(() => {
      const go = (window as unknown as { go: { main: { SQLBinding: { Execute: (q: string, db: string) => Promise<unknown> } } } }).go;
      return go.main.SQLBinding.Execute("GRANT SELECT ON `shop`.`kv` TO 'alice'@'%'", "shop");
    });
    await openSection(page, "shop", "Privileges");
    const account = page.getByTestId("sql-privileges").getByRole("textbox", { name: "Account" }).first();
    await account.fill("alice");
    await page.getByRole("button", { name: "Show grants" }).click();
    const grants = page.getByTestId("sql-grants");
    await expect(grants.getByText(SHOP_LINE, { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

    // A second lookup is answered (with the grant) but its response is held.
    await holdCall(page, "SQLBinding.Execute:SHOW GRANTS");
    await page.getByRole("button", { name: "Show grants" }).click();
    await expect.poll(() => heldCallCount(page, "SQLBinding.Execute:SHOW GRANTS")).toBe(1);
    // Later lookups are not held: park the held one aside.
    await page.evaluate(() => {
      const w = window as unknown as { __QRDB_MOCK_HOLDS__: Record<string, unknown>; __parked__?: unknown };
      w.__parked__ = w.__QRDB_MOCK_HOLDS__["SQLBinding.Execute:SHOW GRANTS"];
      delete w.__QRDB_MOCK_HOLDS__["SQLBinding.Execute:SHOW GRANTS"];
    });

    // Revoke it; the refresh after the revoke shows no grant.
    await grants.getByRole("button", { name: "Revoke" }).click();
    await page.getByTestId("sql-revoke-confirm").getByRole("button", { name: "Revoke" }).click();
    await expect(page.getByText("This account holds no grants.")).toBeVisible({ timeout: LOAD_TIMEOUT });

    // The older response lands last and must be dropped.
    await page.evaluate(() => (window as unknown as { __parked__: { open: () => void } }).__parked__.open());
    await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => resolve(null))));
    await expect(page.getByText(SHOP_LINE, { exact: true })).toHaveCount(0);
    await expect(page.getByText("This account holds no grants.")).toBeVisible();
    await expect(page.getByRole("button", { name: "Show grants" })).toBeEnabled();
  });

  test("a grant lookup still pending when the database changes never lands under the new database", async ({ page }) => {
    // alice holds a grant on shop, none on depot.
    await page.evaluate(() => {
      const go = (window as unknown as { go: { main: { SQLBinding: { Execute: (q: string, db: string) => Promise<unknown> } } } }).go;
      return go.main.SQLBinding.Execute("GRANT SELECT ON `shop`.`kv` TO 'alice'@'%'", "shop");
    });

    await openSection(page, "shop", "Privileges");
    await holdCall(page, "SQLBinding.Execute:SHOW GRANTS");
    await page.getByTestId("sql-privileges").getByRole("textbox", { name: "Account" }).first().fill("alice");
    await page.getByRole("button", { name: "Show grants" }).click();
    await expect.poll(() => heldCallCount(page, "SQLBinding.Execute:SHOW GRANTS")).toBe(1);

    // Move to depot while shop's lookup is pending, then let it complete.
    await openSection(page, "depot", "Privileges");
    await expect(page.getByRole("heading", { name: "Grants on depot" })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await releaseCall(page, "SQLBinding.Execute:SHOW GRANTS");

    // The released lookup completes in microtasks; one frame flushes them.
    await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => resolve(null))));
    // shop's grant must not appear under depot, so nothing offers to revoke it.
    await expect(page.getByText(SHOP_LINE, { exact: true })).toHaveCount(0);
    await expect(page.getByTestId("sql-grants")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Revoke" })).toHaveCount(0);

    // A lookup made on depot shows depot's (empty) grants.
    await page.getByTestId("sql-privileges").getByRole("textbox", { name: "Account" }).first().fill("alice");
    await page.getByRole("button", { name: "Show grants" }).click();
    await expect(page.getByText("This account holds no grants.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(await privilegeStatements(page)).toEqual(["GRANT SELECT ON `shop`.`kv` TO 'alice'@'%'"]);
  });

  test("a table list still pending when the database changes never replaces the new database's tables", async ({ page }) => {
    await seedSchema(page);
    await holdCall(page, "SQLBinding.Execute:SHOW FULL TABLES@shop");
    await openSection(page, "shop", "Schema");
    await expect.poll(() => heldCallCount(page, "SQLBinding.Execute:SHOW FULL TABLES@shop")).toBe(1);

    // Move to depot while shop's listing is pending; depot's lands first.
    await openSection(page, "depot", "Schema");
    const tables = page.getByTestId("sql-schema-tables");
    await expect(tables.getByText("crates", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await releaseCall(page, "SQLBinding.Execute:SHOW FULL TABLES@shop");
    await flushFrame(page);

    // shop's late listing must not replace depot's tables.
    await expect(tables.getByText("orders", { exact: true })).toHaveCount(0);
    await expect(tables.getByText("crates", { exact: true })).toBeVisible();
    await expect(page.getByRole("heading", { name: "Tables in depot" })).toBeVisible();
  });

  test("a describe still pending when another table or database is picked never replaces the newer pick", async ({ page }) => {
    await seedSchema(page);
    await openSection(page, "shop", "Schema");
    const tables = page.getByTestId("sql-schema-tables");
    await expect(tables.getByText("orders", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Describe orders, held; describe items, which lands; release orders.
    await holdCall(page, "SQLBinding.Execute:SHOW COLUMNS@orders");
    await tables.getByText("orders", { exact: true }).click();
    await expect.poll(() => heldCallCount(page, "SQLBinding.Execute:SHOW COLUMNS@orders")).toBe(1);
    await tables.getByText("items", { exact: true }).click();
    const columns = page.getByTestId("sql-schema-columns");
    await expect(columns.getByText("item_sku", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await releaseCall(page, "SQLBinding.Execute:SHOW COLUMNS@orders");
    await flushFrame(page);

    // items' columns stay shown; orders' late describe is dropped.
    await expect(columns.getByText("order_id", { exact: true })).toHaveCount(0);
    await expect(columns.getByText("item_sku", { exact: true })).toBeVisible();
    await expect(page.getByRole("heading", { name: "Table items" })).toBeVisible();
    await expect(page.getByText("Reading orders…")).toHaveCount(0);

    // Describe orders, held; move to depot; release: no shop table shows
    // under depot.
    await holdCall(page, "SQLBinding.Execute:SHOW COLUMNS@orders");
    await tables.getByText("orders", { exact: true }).click();
    await expect.poll(() => heldCallCount(page, "SQLBinding.Execute:SHOW COLUMNS@orders")).toBe(1);
    await openSection(page, "depot", "Schema");
    await expect(tables.getByText("crates", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await releaseCall(page, "SQLBinding.Execute:SHOW COLUMNS@orders");
    await flushFrame(page);
    await expect(page.getByTestId("sql-schema-detail")).toHaveCount(0);
    await expect(page.getByText("Reading orders…")).toHaveCount(0);
  });
});

/** Gives shop two tables and depot one, each table its own columns. */
async function seedSchema(page: Page): Promise<void> {
  await page.evaluate(() => {
    const w = window as unknown as {
      __QRDB_MOCK_SQL_TABLES__?: Record<string, string[]>;
      __QRDB_MOCK_SQL_COLUMNS__?: Record<string, Array<{ Field: string; Type: string }>>;
    };
    w.__QRDB_MOCK_SQL_TABLES__ = { shop: ["orders", "items"], depot: ["crates"] };
    w.__QRDB_MOCK_SQL_COLUMNS__ = {
      orders: [{ Field: "order_id", Type: "int" }],
      items: [{ Field: "item_sku", Type: "varchar(64)" }],
      crates: [{ Field: "crate_id", Type: "int" }],
    };
  });
}

/** A released call completes in microtasks; one frame flushes them. */
async function flushFrame(page: Page): Promise<void> {
  await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => resolve(null))));
}
