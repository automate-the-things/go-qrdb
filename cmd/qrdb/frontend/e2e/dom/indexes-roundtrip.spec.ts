// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * indexes-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Secondary-index round trip against a live daemon: create an index through
 * the Indexes view, write JSON KV entries through the KV Store view, query the
 * index for an exact value, drop the index, and reload the page after each
 * state change to prove the list is read back from the server.
 */

import { test, expect, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const INDEX = "idx-email";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Opens the default (kv-engine) database workspace on its KV Store tab. */
async function openWorkspace(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("system", { exact: true }).first().click();
  await expect(page.getByRole("heading", { name: "Keys", exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Switches the workspace to the named tool tab. */
async function openTab(page: Page, tab: string, heading: string): Promise<void> {
  await page.getByRole("tab", { name: tab, exact: true }).click();
  await expect(page.getByRole("heading", { name: heading, exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Creates a KV entry via the KV Store slide panel. */
async function createEntry(page: Page, key: string, value: string): Promise<void> {
  await page.getByRole("button", { name: "Create entry" }).click();
  await page.locator("input[placeholder='Enter key']").fill(key);
  await page.locator("textarea[placeholder='Enter value (supports JSON)']").fill(value);
  await page.getByRole("button", { name: "Create", exact: true }).last().click();
  await expect(page.getByText(`Created "${key}"`).last()).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test("secondary index round-trips create -> query -> drop against the live backend", async ({
  page,
}) => {
  await openWorkspace(page);
  await openTab(page, "Indexes", "Indexes");
  await expect(page.getByText("No secondary indexes", { exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  // --- Create the index through the real REST path. ----------------------
  await page.getByRole("button", { name: "Create index", exact: true }).first().click();
  const sheet = page.getByTestId("create-index-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByLabel("Index name").fill(INDEX);
  await sheet.getByLabel("Field name").fill("email");
  await sheet.getByRole("button", { name: "Create", exact: true }).click();
  await expect(page.getByText(`Index "${INDEX}" created.`)).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.locator("table").getByText(INDEX, { exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  // A reload reads the index list back from the server.
  await page.reload();
  await openWorkspace(page);
  await openTab(page, "Indexes", "Indexes");
  await expect(page.locator("table").getByText(INDEX, { exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  // --- Write indexed entries through the KV Store view. ------------------
  await openTab(page, "Data", "Keys");
  await createEntry(page, "users/ada", '{"email": "ada@example.com"}');
  await createEntry(page, "users/bob", '{"email": "bob@example.com"}');

  // --- Query the index for one exact value. ------------------------------
  await openTab(page, "Indexes", "Indexes");
  await page.locator("table").getByText(INDEX, { exact: true }).click();
  await expect(page.getByTestId("index-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.keyboard.press("Escape");
  const queryPanel = page.getByTestId("index-query");
  await queryPanel.locator("input[placeholder='exact value']").fill("ada@example.com");
  await queryPanel.getByRole("button", { name: "Query", exact: true }).click();
  const matches = page.getByRole("table", { name: "Matching keys" });
  await expect(matches.getByRole("cell", { name: "users/ada" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(matches.getByRole("cell", { name: "users/bob" })).toHaveCount(0);

  await page.locator("table").getByText(INDEX, { exact: true }).first().click();

  // --- Drop the index and prove it is gone server-side. ------------------
  await page.getByRole("button", { name: "Drop index", exact: true }).click();
  await page.getByRole("button", { name: "Drop", exact: true }).click();
  await expect(page.getByText(`Index "${INDEX}" dropped.`)).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.getByText("No secondary indexes", { exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  await page.reload();
  await openWorkspace(page);
  await openTab(page, "Indexes", "Indexes");
  await expect(page.getByText("No secondary indexes", { exact: true })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.locator("table").getByText(INDEX, { exact: true })).toHaveCount(0);
});

test("a case-insensitive index created in the Indexes view matches values regardless of case", async ({
  page,
}) => {
  const ciIndex = "idx-email-ci";
  await openWorkspace(page);
  await openTab(page, "Indexes", "Indexes");

  // --- Create the index with the Case-insensitive option. ----------------
  await page.getByRole("button", { name: "Create index", exact: true }).first().click();
  const sheet = page.getByTestId("create-index-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await sheet.getByLabel("Index name").fill(ciIndex);
  await sheet.getByLabel("Field name").fill("email");
  const caseInsensitive = sheet.getByTestId("index-create-case-insensitive");
  await caseInsensitive.click();
  await expect(caseInsensitive).toHaveAttribute("aria-checked", "true");
  await sheet.getByRole("button", { name: "Create", exact: true }).click();
  await expect(
    page.getByText(`Index "${ciIndex}" created; lookups on it ignore case.`),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  // --- Write mixed-case values. -------------------------------------------
  await openTab(page, "Data", "Keys");
  await createEntry(page, "users/ada", '{"email": "Ada@Example.COM"}');
  await createEntry(page, "users/bob", '{"email": "bob@example.com"}');

  // --- A lower-case query finds the mixed-case value. ---------------------
  await openTab(page, "Indexes", "Indexes");
  await page.locator("table").getByText(ciIndex, { exact: true }).click();
  await expect(page.getByTestId("index-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.keyboard.press("Escape");
  const queryPanel = page.getByTestId("index-query");
  await queryPanel.locator("input[placeholder='exact value']").fill("ada@example.com");
  await queryPanel.getByRole("button", { name: "Query", exact: true }).click();
  const matches = page.getByRole("table", { name: "Matching keys" });
  await expect(matches.getByRole("cell", { name: "users/ada" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(matches.getByRole("cell", { name: "users/bob" })).toHaveCount(0);
});
