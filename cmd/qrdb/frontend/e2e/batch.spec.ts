// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

const batchState = {
  ...secondLaunchEmbeddedState,
  databases: [
    { name: "batch-db", backend: "pebble", status: "open" },
  ],
};

/** Navigate to Batch tab. */
async function navigateToBatch(page: import("@playwright/test").Page): Promise<void> {
  await page.goto("/");
  const sidebar = page.locator("aside");
  await sidebar.getByText("batch-db").click();
  await expect(page.locator(".breadcrumbs").getByText("batch-db", { exact: false })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.getByRole("tablist", { name: "Database tools" }).getByText("Batch", { exact: true }).click();
}

test.describe("Batch View", () => {
  test.use({ mockState: batchState });

  test("shows empty state with no operations", async ({ page }) => {
    await navigateToBatch(page);
    await expect(page.getByText("No operations defined")).toBeVisible();
    await expect(page.getByText("Batch operations (0)")).toBeVisible();
  });

  test("add put operation shows form fields", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();

    // Verify operation row appears
    await expect(page.getByText("Batch operations (1)")).toBeVisible();

    // Verify Type, Key, Value fields
    await expect(page.getByTestId("batch-op-type").first()).toBeVisible();
    await expect(page.locator("input[placeholder='Key']").first()).toBeVisible();
    await expect(page.locator("input[placeholder='Value']").first()).toBeVisible();
  });

  test("add multiple operations and execute", async ({ page }) => {
    await navigateToBatch(page);

    // Add first PUT op
    await page.getByRole("button", { name: "Add operation" }).click();
    await page.locator("input[placeholder='Key']").first().fill("key1");
    await page.locator("input[placeholder='Value']").first().fill("val1");

    // Add second PUT op
    await page.getByRole("button", { name: "Add operation" }).click();
    const keyInputs = page.locator("input[placeholder='Key']");
    const valInputs = page.locator("input[placeholder='Value']");
    await keyInputs.nth(1).fill("key2");
    await valInputs.nth(1).fill("val2");

    await expect(page.getByText("Batch operations (2)")).toBeVisible();

    // Execute
    await page.getByRole("button", { name: "Execute batch" }).click();
    await expect(page.getByText("Batch executed successfully")).toBeVisible({ timeout: 5_000 });

    // Results table should appear
    await expect(page.getByRole("heading", { name: "Batch results" })).toBeVisible();
  });

  test("execute without operations shows warning", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Execute batch" }).click();
    await expect(page.getByText("Add at least one operation")).toBeVisible({ timeout: 5_000 });
  });

  test("execute with empty key shows warning", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();
    // Leave key empty
    await page.getByRole("button", { name: "Execute batch" }).click();

    await expect(page.getByText("All operations must have a key")).toBeVisible({ timeout: 5_000 });
  });

  test("remove operation from list", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();
    await expect(page.getByText("Batch operations (1)")).toBeVisible();

    await page.getByRole("button", { name: "Remove operation" }).click();
    await expect(page.getByText("Batch operations (0)")).toBeVisible();
    await expect(page.getByText("No operations defined")).toBeVisible();
  });

  test("reset clears all operations", async ({ page }) => {
    await navigateToBatch(page);

    // Add two ops
    await page.getByRole("button", { name: "Add operation" }).click();
    await page.getByRole("button", { name: "Add operation" }).click();
    await expect(page.getByText("Batch operations (2)")).toBeVisible();

    // Reset
    await page.getByRole("button", { name: "Reset" }).click();
    await expect(page.getByText("Batch operations (0)")).toBeVisible();
  });

  test("reorder operations with move buttons", async ({ page }) => {
    await navigateToBatch(page);

    // Add two ops with different keys
    await page.getByRole("button", { name: "Add operation" }).click();
    await page.locator("input[placeholder='Key']").first().fill("first");

    await page.getByRole("button", { name: "Add operation" }).click();
    await page.locator("input[placeholder='Key']").nth(1).fill("second");

    // Move second up
    const moveUpButtons = page.locator("[aria-label='Move up']");
    await moveUpButtons.nth(1).click();

    // Verify order swapped: "second" should now be first
    const keyInputs = page.locator("input[placeholder='Key']");
    await expect(keyInputs.first()).toHaveValue("second");
    await expect(keyInputs.nth(1)).toHaveValue("first");
  });

  test("switching operation type shows/hides value field", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();

    // PUT type shows Value field
    await expect(page.locator("input[placeholder='Value']")).toBeVisible();

    // Switch to DELETE type
    await page.getByTestId("batch-op-type").first().selectOption("2"); // OP_DELETE = 2

    // Value field should be hidden for DELETE
    await expect(page.locator("input[placeholder='Value']")).not.toBeVisible();

    // Switch to delete_range type
    await page.getByTestId("batch-op-type").first().selectOption("3"); // OP_RANGE = 3

    // Range End field should appear
    await expect(page.locator("input[placeholder='End key (exclusive)']")).toBeVisible();
  });

  test("lists the server's value codecs from batch.availableCodecs", async ({ page }) => {
    await navigateToBatch(page);

    const codecs = page.getByTestId("batch-codecs");
    await expect(codecs).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(codecs.getByTestId("batch-codec")).toHaveText([
      "avro",
      "bson",
      "json",
      "msgpack",
      "protobuf",
      "yaml",
    ]);
    await expect(codecs.getByTestId("batch-codecs-fallback")).toHaveCount(0);
  });

  test("falls back to the default codec when availableCodecs fails", async ({ page }) => {
    await page.goto("/");
    await page.locator("aside").getByText("batch-db").click();
    await expect(page.locator(".breadcrumbs").getByText("batch-db", { exact: false })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await injectError(page, "BatchBinding.AvailableCodecs", "codec registry unavailable");
    await page.getByRole("tablist", { name: "Database tools" }).getByText("Batch", { exact: true }).click();

    const codecs = page.getByTestId("batch-codecs");
    await expect(codecs.getByTestId("batch-codecs-fallback")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(codecs.getByTestId("batch-codec")).toHaveText(["json"]);
    await expect(page.getByText("codec registry unavailable")).toBeVisible();
  });

  // Row 1881: the Operations tab shows the one revision the batch
  // committed at (BatchResponse.revision), through the desktop client.
  // The mock answers the server's rule: a batch with a put or delete
  // commits at the next revision (101, then 102), a read-only batch 0.
  test("shows the committed revision after a batch with writes", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();
    await page.getByRole("button", { name: "Add operation" }).click();
    const keyInputs = page.locator("input[placeholder='Key']");
    const valInputs = page.locator("input[placeholder='Value']");
    await keyInputs.nth(0).fill("rev-a");
    await valInputs.nth(0).fill("1");
    await keyInputs.nth(1).fill("rev-b");
    await valInputs.nth(1).fill("2");
    await page.getByRole("button", { name: "Execute batch" }).click();

    const revision = page.getByTestId("batch-revision");
    await expect(revision).toBeVisible({ timeout: 5_000 });
    await expect(revision).toContainText("Committed at revision");
    await expect(page.getByTestId("batch-revision-value")).toHaveText("101");
    await expect(page.getByTestId("batch-revision-none")).toHaveCount(0);

    // A second batch with one put commits at the next revision.
    await page.getByRole("button", { name: "Reset" }).click();
    await expect(revision).toHaveCount(0);
    await page.getByRole("button", { name: "Add operation" }).click();
    await page.locator("input[placeholder='Key']").first().fill("rev-c");
    await page.locator("input[placeholder='Value']").first().fill("3");
    await page.getByRole("button", { name: "Execute batch" }).click();
    await expect(page.getByTestId("batch-revision-value")).toHaveText("102", { timeout: 5_000 });
  });

  test("a read-only batch says nothing was committed", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();
    await page.getByTestId("batch-op-type").first().selectOption("1"); // OP_GET = 1
    await page.locator("input[placeholder='Key']").first().fill("rev-read");
    await page.getByRole("button", { name: "Execute batch" }).click();

    await expect(page.getByTestId("batch-revision-none")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("batch-revision-none")).toHaveText(
      "No put or delete in this batch; nothing was committed.",
    );
    await expect(page.getByTestId("batch-revision")).toHaveCount(0);
  });

  test("a failed batch shows the error and no revision", async ({ page }) => {
    await navigateToBatch(page);

    await page.getByRole("button", { name: "Add operation" }).click();
    await page.locator("input[placeholder='Key']").first().fill("rev-fail");
    await page.locator("input[placeholder='Value']").first().fill("1");
    await page.getByRole("button", { name: "Execute batch" }).click();
    await expect(page.getByTestId("batch-revision-value")).toHaveText("101", { timeout: 5_000 });

    await injectError(page, "BatchBinding.Execute", "raft: no leader for the batch");
    await page.getByRole("button", { name: "Execute batch" }).click();

    await expect(page.getByText("raft: no leader for the batch")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("batch-revision")).toHaveCount(0);
    await expect(page.getByTestId("batch-revision-none")).toHaveCount(0);
    await expect(page.getByTestId("batch-results")).toHaveCount(0);
  });
});
