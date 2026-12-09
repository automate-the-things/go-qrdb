// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * #1880: the Data tab reads at a chosen consistency level, writes with a
 * chosen write mode, puts only if absent and compares and swaps. Every
 * action states its outcome; refusals name what failed and how to fix it.
 *
 * Routing is proven by failing the one binding each control must reach
 * (KVBinding.GetWithConsistency, PutWithMode, PutIfAbsent, CompareAndSwap):
 * the failure reaches the screen only if the view called that binding.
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
const TOAST_TIMEOUT = 5_000;

const kvState = {
  ...secondLaunchEmbeddedState,
  databases: [{ name: "test-kv", backend: "pebble", status: "open" }],
};

async function navigateToKV(page: Page): Promise<void> {
  await page.goto("/");
  await page.locator("aside").getByText("test-kv").click();
  await expect(page.locator(".breadcrumbs").getByText("test-kv", { exact: false })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

// createSheet is the KV Explorer's create form, a sheet titled "Create entry"
// opened from the header's "Create entry" button.
function createSheet(page: Page) {
  return page.getByRole("dialog", { name: "Create entry" });
}

async function openCreate(page: Page, key: string, value: string): Promise<void> {
  await page.getByRole("button", { name: "Create entry", exact: true }).click();
  await expect(createSheet(page)).toBeVisible();
  await page.locator("input[placeholder='Enter key']").fill(key);
  await page.locator("textarea[placeholder='Enter value (supports JSON)']").fill(value);
}

async function submitCreate(page: Page): Promise<void> {
  await page.getByRole("button", { name: "Create", exact: true }).last().click();
}

async function createEntry(page: Page, key: string, value: string): Promise<void> {
  await openCreate(page, key, value);
  await submitCreate(page);
  await expect(page.getByText(`Created "${key}"`)).toBeVisible({ timeout: TOAST_TIMEOUT });
}

// selectKey opens a key's details from the entries table. An unscoped
// substring match would hit the sidebar instead ("ver" is in "Servers",
// "lock" in "Locks").
async function selectKey(page: Page, key: string): Promise<void> {
  await page.locator("table").getByText(key, { exact: true }).first().click();
}

test.describe("KV Explorer consistency, write mode and guarded writes (#1880)", () => {
  test.use({ mockState: kvState });

  test("re-reads a key at the chosen consistency level and states it", async ({ page }) => {
    await navigateToKV(page);
    await createEntry(page, "conf", "v1");

    await page.getByTestId("kv-read-consistency").selectOption("eventual");
    await selectKey(page, "conf");
    const detail = page.getByLabel("Details");
    await expect(detail.getByText("v1")).toBeVisible();

    await page.getByTestId("kv-reread").click();
    await expect(page.getByText('Read "conf" at eventual consistency')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
  });

  test("a non-default level reads through GetWithConsistency and names a failure", async ({
    page,
  }) => {
    await navigateToKV(page);
    await createEntry(page, "conf", "v1");
    await page.getByTestId("kv-read-consistency").selectOption("strong");
    await selectKey(page, "conf");
    await expect(page.getByLabel("Details").getByText("v1")).toBeVisible();

    await injectError(page, "KVBinding.GetWithConsistency", "not the leader");
    await page.getByTestId("kv-reread").click();
    await expect(page.getByText('Reading "conf" (strong) failed: not the leader')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await clearError(page, "KVBinding.GetWithConsistency");
  });

  test("opening a live table row reads it at the chosen level, not the listing's value", async ({
    page,
  }) => {
    await navigateToKV(page);
    await createEntry(page, "conf", "v1");
    await page.getByTestId("kv-read-consistency").selectOption("strong");

    // The row open must reach GetWithConsistency: a failure there reaches
    // the screen only if the view read the key instead of reusing the scan.
    await injectError(page, "KVBinding.GetWithConsistency", "not the leader");
    await selectKey(page, "conf");
    await expect(page.getByText('Reading "conf" (strong) failed: not the leader')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await clearError(page, "KVBinding.GetWithConsistency");

    await selectKey(page, "conf");
    await expect(page.getByLabel("Details").getByText("v1")).toBeVisible();
  });

  test("go to key reads once at an eventual level, with no linearizable exists preflight", async ({
    page,
  }) => {
    await navigateToKV(page);
    await createEntry(page, "conf", "v1");
    await page.getByTestId("kv-read-consistency").selectOption("eventual");

    // Quorum is lost: the default-level Exists and Get fail, the eventual
    // read still answers.
    await injectError(page, "KVBinding.Exists", "no quorum");
    await injectError(page, "KVBinding.Get", "no quorum");
    await page.getByLabel("Go to key").fill("conf");
    await page.getByRole("button", { name: "Go", exact: true }).click();
    await expect(page.getByLabel("Details").getByText("v1")).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await expect(page.getByText("no quorum")).toHaveCount(0);

    // The details panel is modal: close it, as a user would, before the
    // next Go to key.
    await page.getByLabel("Details").getByRole("button", { name: "Close", exact: true }).click();
    await expect(page.getByRole("dialog", { name: "Details" })).toHaveCount(0);

    // A missing key is reported from that same read.
    await page.getByLabel("Go to key").fill("missing/key");
    await page.getByRole("button", { name: "Go", exact: true }).click();
    await expect(page.getByText('Key "missing/key" does not exist.')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await clearError(page, "KVBinding.Exists");
    await clearError(page, "KVBinding.Get");
  });

  test("creates with a chosen write mode and states the mode", async ({ page }) => {
    await navigateToKV(page);
    await openCreate(page, "fast", "x");
    await page.getByTestId("kv-write-mode").selectOption("wal_durable");
    await submitCreate(page);
    await expect(page.getByText('Created "fast" (write mode wal_durable)')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await expect(page.getByText("1 entries")).toBeVisible();
  });

  test("a write mode reaches PutWithMode and its refusal is shown", async ({ page }) => {
    await navigateToKV(page);
    await injectError(
      page,
      "KVBinding.PutWithMode",
      "write mode batched is not enabled on this node",
    );
    await openCreate(page, "fast", "x");
    await page.getByTestId("kv-write-mode").selectOption("batched");
    await submitCreate(page);
    await expect(page.getByText("write mode batched is not enabled on this node")).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await clearError(page, "KVBinding.PutWithMode");
  });

  test("put-if-absent stores a new key and refuses an existing one", async ({ page }) => {
    await navigateToKV(page);

    await openCreate(page, "lock", "owner-1");
    await page.getByTestId("kv-if-absent").check();
    await expect(page.getByTestId("kv-write-mode")).toBeDisabled();
    await submitCreate(page);
    await expect(page.getByText('Created "lock" (it did not exist)')).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });

    await openCreate(page, "lock", "owner-2");
    await page.getByTestId("kv-if-absent").check();
    await submitCreate(page);
    await expect(
      page.getByText(
        'Key "lock" already exists; nothing was written. Untick "Only if absent" to overwrite it.',
      ),
    ).toBeVisible({ timeout: TOAST_TIMEOUT });
    // The form stays open so the user can change the key or untick.
    await expect(createSheet(page)).toBeVisible();

    await page.getByRole("button", { name: "Cancel" }).last().click();
    await selectKey(page, "lock");
    await expect(page.getByLabel("Details").getByText("owner-1")).toBeVisible();
  });

  test("compare-and-swap replaces a matching value", async ({ page }) => {
    await navigateToKV(page);
    await createEntry(page, "ver", "1");
    await selectKey(page, "ver");

    await page.getByTestId("kv-cas-open").click();
    const form = page.getByTestId("kv-cas-form");
    await expect(form.getByLabel("Expected value")).toHaveValue("1");
    await form.getByLabel("New value").fill("2");
    await page.getByRole("button", { name: "Swap", exact: true }).click();

    await expect(
      page.getByText('Swapped "ver": the expected value matched and was replaced.'),
    ).toBeVisible({
      timeout: TOAST_TIMEOUT,
    });
    await expect(page.getByLabel("Details").getByText("2", { exact: true })).toBeVisible();
  });

  test("compare-and-swap on a stale expected value writes nothing and says how to recover", async ({
    page,
  }) => {
    await navigateToKV(page);
    await createEntry(page, "ver", "1");
    await selectKey(page, "ver");

    await page.getByTestId("kv-cas-open").click();
    const form = page.getByTestId("kv-cas-form");
    await form.getByLabel("Expected value").fill("0");
    await form.getByLabel("New value").fill("2");
    await page.getByRole("button", { name: "Swap", exact: true }).click();

    await expect(
      page.getByText(
        'Not swapped: "ver" no longer holds the expected value, or it was deleted. Nothing was written; re-read the key and try again.',
      ),
    ).toBeVisible({ timeout: TOAST_TIMEOUT });
    await expect(form).toBeVisible();
  });

  test("a compare-and-swap refusal names the operation and the reason", async ({ page }) => {
    await navigateToKV(page);
    await createEntry(page, "ver", "1");
    await selectKey(page, "ver");

    await injectError(page, "KVBinding.CompareAndSwap", "permission denied: kv write on ver");
    await page.getByTestId("kv-cas-open").click();
    await page.getByTestId("kv-cas-form").getByLabel("New value").fill("2");
    await page.getByRole("button", { name: "Swap", exact: true }).click();
    await expect(
      page.getByText('Compare-and-swap on "ver" failed: permission denied: kv write on ver'),
    ).toBeVisible({ timeout: TOAST_TIMEOUT });
    await clearError(page, "KVBinding.CompareAndSwap");
  });

  test("an empty new value is refused before anything is sent", async ({ page }) => {
    await navigateToKV(page);
    await createEntry(page, "ver", "1");
    await selectKey(page, "ver");
    await page.getByTestId("kv-cas-open").click();
    await page.getByRole("button", { name: "Swap", exact: true }).click();
    await expect(page.getByText("New value is required.")).toBeVisible({ timeout: TOAST_TIMEOUT });
  });
});
