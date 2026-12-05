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

/**
 * Collections CRUD operations: create, insert documents, verify, delete document,
 * and delete collection — testing the full lifecycle end-to-end.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const collectionCrudState = {
  ...secondLaunchEmbeddedState,
  databases: [
    { name: "crud-db", backend: "pebble", status: "open" },
  ],
};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigate to the Collections tab of the crud-db database. */
async function navigateToCollections(page: Page): Promise<void> {
  await page.goto("/");
  await page.locator("aside").getByText("crud-db").click();
  await expect(page.locator(".breadcrumbs").getByText("crud-db", { exact: false })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page
    .getByRole("tablist", { name: "Database tools" }).getByText("Collections", { exact: true })
    .click();
  await expect(
    page.getByRole("tablist", { name: "Database tools" }).getByText("Collections", { exact: true }),
  ).toBeVisible();
}

/** Create a collection with the given name and optional id strategy. */
async function createCollection(
  page: Page,
  name: string,
  idStrategy: string = "unix_nano",
): Promise<void> {
  await page.getByRole("button", { name: "Create collection" }).click();
  await expect(
    page.getByRole("heading", { name: "Create collection" }),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page
    .locator("input[placeholder='Enter collection name']")
    .fill(name);
  if (idStrategy !== "unix_nano") {
    await page.locator("select").selectOption(idStrategy);
  }
  await page
    .getByRole("button", { name: "Create", exact: true })
    .last()
    .click();
  await expect(page.getByText(`Collection "${name}" created`)).toBeVisible({
    timeout: 5_000,
  });
}

/** Select a collection from the panel. */
async function selectCollection(page: Page, name: string): Promise<void> {
  await page.getByRole("button", { name: new RegExp(name) }).first().click();
  await expect(page.getByTestId("collection-detail").getByRole("heading", { name: name })).toBeVisible({
    timeout: 5_000,
  });
}

/** Insert a document via the Documents inner tab using JSON mode. */
async function insertDocument(page: Page, json: string): Promise<void> {
  await page.getByRole("tab", { name: "Documents" }).click();
  const insertBtn = page
    .locator("main")
    .getByRole("button", { name: "Insert", exact: true });
  await expect(insertBtn).toBeVisible({ timeout: 5_000 });
  await insertBtn.click();

  const modal = page.getByRole("dialog");
  await expect(modal).toBeVisible({ timeout: 5_000 });
  await modal.getByRole("radio", { name: "JSON", exact: true }).click();
  await modal.locator("textarea").fill(json);
  await modal.getByRole("button", { name: "Insert", exact: true }).click();
  await expect(page.getByText("Document inserted.").first()).toBeVisible({
    timeout: 5_000,
  });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Collections CRUD - edit link", () => {
  // Seeded: the mock's collection stores are rebuilt on every load.
  test.use({
    mockState: {
      ...collectionCrudState,
      seedCollections: [{ database: "crud-db", name: "seeded", documents: { "42": { label: "seeded-doc" } } }],
    },
  });

  test("a document's edit link, opened directly and reloaded, edits that document and Save updates it", async ({ page }) => {
    await navigateToCollections(page);
    await selectCollection(page, "seeded");
    await page.getByTestId("document-table").getByText("seeded-doc").first().click();
    await page.getByRole("button", { name: "Edit", exact: true }).click();
    await expect(page).toHaveURL(/sheet=coll-doc-edit-seeded/);
    const editUrl = page.url();

    // Open the edit link from a fresh page, then reload it.
    await page.goto("/");
    await page.goto(editUrl);
    await page.reload();

    const form = page.getByTestId("document-form-sheet");
    const editId = form.locator("#document-edit-id");
    await expect(editId).toHaveValue("42", { timeout: LOAD_TIMEOUT });
    await form.getByRole("radio", { name: "JSON", exact: true }).click();
    await expect(form.locator("textarea")).toHaveValue(/seeded-doc/);

    await page.evaluate(() => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as Record<string, Record<string, Record<string, (...a: unknown[]) => Promise<unknown>>>>;
      const binding = go.main.CollectionBinding;
      const calls: string[] = [];
      w.__docCalls = calls;
      for (const name of ["InsertDocument", "UpdateDocument"]) {
        const real = binding[name];
        binding[name] = (...a: unknown[]) => {
          calls.push(name);
          return real(...a);
        };
      }
    });
    await form.getByRole("button", { name: "Save", exact: true }).click();
    await expect(page.getByText("Document 42 updated.").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(await page.evaluate(() => (window as unknown as Record<string, unknown>).__docCalls)).toEqual(["UpdateDocument"]);
  });
});

test.describe("Collections CRUD", () => {
  test.use({ mockState: collectionCrudState });

  // -------------------------------------------------------------------------
  // Collection creation
  // -------------------------------------------------------------------------

  test("creates a collection with default id strategy", async ({ page }) => {
    await navigateToCollections(page);
    await createCollection(page, "orders");

    // Collection should appear in the left panel
    await expect(
      page.getByRole("button", { name: /orders/ }).first(),
    ).toBeVisible();
  });

  test("creates a collection with increment id strategy", async ({ page }) => {
    await navigateToCollections(page);
    // Valid id strategies are: unix_nano, increment, field_hash (not uuid)
    await createCollection(page, "products", "increment");

    await expect(
      page.getByRole("button", { name: /products/ }).first(),
    ).toBeVisible();
  });

  test("shows error when creating duplicate collection", async ({ page }) => {
    await navigateToCollections(page);
    await createCollection(page, "items");

    // Try to create again with the same name
    await injectError(page, "CollectionBinding.Create", "collection already exists");
    await page.getByRole("button", { name: "Create collection" }).click();
    await page
      .locator("input[placeholder='Enter collection name']")
      .fill("items");
    await page
      .getByRole("button", { name: "Create", exact: true })
      .last()
      .click();
    await expect(
      page.getByText("collection already exists"),
    ).toBeVisible({ timeout: 5_000 });
    await clearError(page, "CollectionBinding.Create");
  });

  // -------------------------------------------------------------------------
  // Document insertion
  // -------------------------------------------------------------------------

  test("inserts a document with fields and it appears in the list", async ({
    page,
  }) => {
    await navigateToCollections(page);
    await createCollection(page, "customers");
    await selectCollection(page, "customers");
    await insertDocument(
      page,
      JSON.stringify({ name: "Alice", email: "alice@example.com", age: 30 }),
    );

    // Document row should be visible
    await expect(page.getByText("alice@example.com").first()).toBeVisible({
      timeout: 5_000,
    });
  });

  test("inserts multiple documents and verifies count", async ({ page }) => {
    await navigateToCollections(page);
    await createCollection(page, "multi-docs");
    await selectCollection(page, "multi-docs");
    await insertDocument(page, JSON.stringify({ key: "first" }));
    await insertDocument(page, JSON.stringify({ key: "second" }));

    // Both rows should be visible
    await expect(page.getByText("first").first()).toBeVisible();
    await expect(page.getByText("second").first()).toBeVisible();
  });

  // -------------------------------------------------------------------------
  // Document deletion
  // -------------------------------------------------------------------------

  test("deletes a document and verifies it is removed from the list", async ({
    page,
  }) => {
    await navigateToCollections(page);
    await createCollection(page, "del-docs");
    await selectCollection(page, "del-docs");
    await insertDocument(page, JSON.stringify({ label: "to-delete" }));

    // The document row should be visible
    await expect(page.getByText("to-delete").first()).toBeVisible();

    // Select the row, then delete it through the bulk action and its confirm.
    await page.getByTestId("document-table").locator("tbody").getByRole("checkbox").first().check();
    await page.getByRole("button", { name: "Delete 1 selected" }).click();
    await page.getByTestId("document-bulk-delete-confirm-confirm").click();

    await expect(page.getByText("to-delete")).not.toBeVisible({
      timeout: 5_000,
    });
  });

  test("Back and Forward to a document's edit sheet edit that document and Save updates it", async ({ page }) => {
    await navigateToCollections(page);
    await createCollection(page, "edit-docs");
    await selectCollection(page, "edit-docs");
    await insertDocument(page, JSON.stringify({ label: "to-edit" }));

    // Record which document binding a save reaches.
    await page.evaluate(() => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as Record<string, Record<string, Record<string, (...a: unknown[]) => Promise<unknown>>>>;
      const binding = go.main.CollectionBinding;
      const calls: string[] = [];
      w.__docCalls = calls;
      for (const name of ["InsertDocument", "UpdateDocument"]) {
        const real = binding[name];
        binding[name] = (...a: unknown[]) => {
          calls.push(name);
          return real(...a);
        };
      }
    });
    const docCalls = (): Promise<unknown> =>
      page.evaluate(() => (window as unknown as Record<string, unknown>).__docCalls);

    // Open the document, Edit, close the sheet.
    await page.getByTestId("document-table").getByText("to-edit").first().click();
    await expect(page).toHaveURL(/sheet=coll-document-/);
    await page.getByRole("button", { name: "Edit", exact: true }).click();
    const form = page.getByTestId("document-form-sheet");
    const editId = form.locator("#document-edit-id");
    await expect(editId).toBeVisible({ timeout: 5_000 });
    const id = await editId.inputValue();
    await expect(page).toHaveURL(/sheet=coll-doc-edit-/);
    await page.keyboard.press("Escape");
    await expect(form).toBeHidden();

    // Back returns to the edit form of that document, loaded.
    await page.goBack();
    await expect(page).toHaveURL(/sheet=coll-doc-edit-/);
    await expect(editId).toHaveValue(id, { timeout: 5_000 });
    await form.getByRole("radio", { name: "JSON", exact: true }).click();
    await expect(form.locator("textarea")).toHaveValue(/to-edit/);

    // Back to the document, Forward to its edit form again.
    await page.goBack();
    await expect(page).toHaveURL(/sheet=coll-document-/);
    await page.goForward();
    await expect(page).toHaveURL(/sheet=coll-doc-edit-/);
    await expect(editId).toHaveValue(id, { timeout: 5_000 });

    // Save updates the document; it never inserts.
    await form.getByRole("button", { name: "Save", exact: true }).click();
    await expect(page.getByText(`Document ${id} updated.`).first()).toBeVisible({ timeout: 5_000 });
    expect(await docCalls()).toEqual(["UpdateDocument"]);
  });

  test("shows error when document deletion fails", async ({ page }) => {
    await navigateToCollections(page);
    await createCollection(page, "del-err-docs");
    await selectCollection(page, "del-err-docs");
    await insertDocument(page, JSON.stringify({ label: "error-doc" }));

    await injectError(
      page,
      "CollectionBinding.DeleteDocument",
      "delete failed",
    );

    // The bulk delete reports a partial failure: "Deleted N, failed N."
    await page.getByTestId("document-table").locator("tbody").getByRole("checkbox").first().check();
    await page.getByRole("button", { name: "Delete 1 selected" }).click();
    await page.getByTestId("document-bulk-delete-confirm-confirm").click();
    await expect(page.getByText("Deleted 0, failed 1.")).toBeVisible({ timeout: 5_000 });

    await clearError(page, "CollectionBinding.DeleteDocument");
  });

  // -------------------------------------------------------------------------
  // Collection deletion
  // -------------------------------------------------------------------------

  test("drops a collection and verifies it disappears from the panel", async ({
    page,
  }) => {
    await navigateToCollections(page);
    await createCollection(page, "to-drop");

    // Collection should appear in the panel
    await expect(
      page.getByRole("button", { name: /to-drop/ }).first(),
    ).toBeVisible();

    // Select the collection
    await selectCollection(page, "to-drop");

    // The drop button has aria-label "Drop collection to-drop" (a span[role=button])
    const dropBtn = page.locator("[aria-label='Drop collection to-drop']");
    if (await dropBtn.isVisible({ timeout: 3_000 })) {
      await dropBtn.click();
    } else {
      // Fallback: look for any Drop/Delete Collection button
      const altDropBtn = page.getByRole("button", { name: /Drop|Delete Collection/i }).first();
      await expect(altDropBtn).toBeVisible({ timeout: 5_000 });
      await altDropBtn.click();
    }

    // Confirm if a modal appears
    const confirmBtn = page.locator("button").filter({ hasText: /Drop|Confirm/i }).last();
    if (await confirmBtn.isVisible({ timeout: 2_000 })) {
      await confirmBtn.click();
    }

    // Verify the collection no longer appears in the sidebar list.
    // Scope to the collection sidebar list to avoid matching stale/hidden elements.
    await expect(
      page.locator("[aria-label='Drop collection to-drop']"),
    ).not.toBeVisible({ timeout: 5_000 });
  });

  test("shows error when collection creation fails", async ({ page }) => {
    await navigateToCollections(page);
    await injectError(
      page,
      "CollectionBinding.Create",
      "storage unavailable",
    );
    await page.getByRole("button", { name: "Create collection" }).click();
    await page
      .locator("input[placeholder='Enter collection name']")
      .fill("fail-coll");
    await page
      .getByRole("button", { name: "Create", exact: true })
      .last()
      .click();
    await expect(page.getByText("storage unavailable")).toBeVisible({
      timeout: 5_000,
    });
    await clearError(page, "CollectionBinding.Create");
  });
});
