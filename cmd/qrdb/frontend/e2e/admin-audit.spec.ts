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
 * Admin Audit Log tests, exercising the real compliance-grade audit query
 * API (client.audit.query -> AuditBinding.Query) rather than the retired
 * KV-prefix-scan placeholder. The mock AuditBinding.Query returns two
 * fixed events (actor "admin"/resource "barrier" and actor "alice"/tenant
 * "acme") and supports server-side filtering by actor/resource/action/
 * outcome/tenant, mirroring the real REST handler's query parameters.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
  holdCall,
  heldCallCount,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

/** Navigates to the Audit Log admin section. */
async function navigateToAuditLog(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Audit Log", { exact: true }).click();
  await expect(page.locator(".breadcrumbs").getByText("Audit Log")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/**
 * Sets the actor filter and submits the filter form in the page: an open
 * sheet may make the form inert, so it is not clicked.
 */
async function submitActorFilter(page: Page, actor: string): Promise<void> {
  await page.evaluate((value: string) => {
    const input = document.querySelector<HTMLInputElement>('[data-testid="audit-filter-actor"]');
    const form = document.querySelector<HTMLFormElement>('[data-testid="audit-filters"]');
    if (input === null || form === null) throw new Error("audit filter form not found");
    input.value = value;
    input.dispatchEvent(new Event("input", { bubbles: true }));
    form.requestSubmit();
  }, actor);
}

test.describe("Admin - Audit Log", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows audit events from the query API on load", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(main.getByText("alice").first()).toBeVisible();
    await expect(main.getByText("unseal")).toBeVisible();
    await expect(main.getByText("barrier")).toBeVisible();
  });

  test("filter by actor narrows results", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await main.getByPlaceholder("Filter by actor").fill("alice");
    await main.getByRole("button", { name: "Apply" }).click();

    await expect(main.getByText("alice").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.locator("table tbody").getByText("admin")).not.toBeVisible();
  });

  test("filter by outcome via the select narrows results", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await main.getByLabel("Outcome").selectOption("success");
    await main.getByRole("button", { name: "Apply" }).click();

    // Both mock events have outcome "success", so both remain visible.
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(main.getByText("alice").first()).toBeVisible();
  });

  test("clear filters restores the default query", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await main.getByPlaceholder("Filter by actor").fill("alice");
    await main.getByRole("button", { name: "Apply" }).click();
    await expect(page.locator("table tbody").getByText("admin")).not.toBeVisible();

    await main.getByRole("button", { name: "Clear" }).click();

    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(main.getByText("alice").first()).toBeVisible();
  });

  test("no-match filter shows the empty message", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await main.getByPlaceholder("Filter by actor").fill("nonexistent-actor-xyz");
    await main.getByRole("button", { name: "Apply" }).click();

    await expect(main.getByText("No audit events match these filters.")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("clicking an event row opens the detail panel", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("table tbody tr").first().locator("td").first().click();

    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeVisible();
    await expect(page.getByText("Request ID")).toBeVisible();
  });

  test("an open event sheet follows its event across a refetch (#1824)", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("table tbody tr").filter({ hasText: "admin" }).locator("td").first().click();
    const sheet = page.getByTestId("audit-event-sheet");
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeVisible();
    await expect(sheet.getByText("unseal on barrier")).toBeVisible();

    // Refetch with the actor filter while the sheet stays open: the sheet may
    // make the form inert, so the filter is set and submitted in the page.
    await page.evaluate(() => {
      const input = document.querySelector<HTMLInputElement>('[data-testid="audit-filter-actor"]');
      const form = document.querySelector<HTMLFormElement>('[data-testid="audit-filters"]');
      if (input === null || form === null) throw new Error("audit filter form not found");
      input.value = "alice";
      input.dispatchEvent(new Event("input", { bubbles: true }));
      form.requestSubmit();
    });
    await expect(page.locator("table tbody tr")).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await expect(page.locator("table tbody")).toContainText("alice");

    // admin's event left the list, so its sheet closes; alice's never shows.
    await expect(page.getByText("create on tenant:acme")).toHaveCount(0);
    await expect(page.getByText("req-2")).toHaveCount(0);
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeHidden();
    // Closing it drops sheet from the URL, so a reload cannot reopen it.
    await expect(page).not.toHaveURL(/[?&]sheet=/);
  });

  test("an open event sheet stays on its event when the event moves row (#1824)", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    // alice's event is the second row of the unfiltered list.
    const rowsBefore = page.locator("table tbody tr");
    await expect(rowsBefore).toHaveCount(2);
    await expect(rowsBefore.nth(1)).toContainText("alice");
    await rowsBefore.nth(1).locator("td").first().click();
    const sheet = page.getByTestId("audit-event-sheet");
    await expect(sheet.getByText("req-2")).toBeVisible();
    await expect(page).toHaveURL(/[?&]sheet=audit-/);
    const sheetURL = page.url();

    // The filter keeps alice's event and makes it the first row.
    await submitActorFilter(page, "alice");
    await expect(page.locator("table tbody tr")).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await expect(page.locator("table tbody tr").first()).toContainText("alice");

    // The sheet still shows that event under the same URL.
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeVisible();
    await expect(sheet.getByText("req-2")).toBeVisible();
    await expect(page).toHaveURL(sheetURL);
  });

  test("an older query answering after a newer one leaves the open event sheet (#1824)", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("table tbody tr").filter({ hasText: "admin" }).locator("td").first().click();
    const sheet = page.getByTestId("audit-event-sheet");
    await expect(sheet.getByText("unseal on barrier")).toBeVisible();

    // Apply (actor alice: without the open event) is held in flight.
    await holdCall(page, "AuditBinding.Query");
    await submitActorFilter(page, "alice");
    await expect.poll(() => heldCallCount(page, "AuditBinding.Query"), { timeout: LOAD_TIMEOUT }).toBe(1);

    // Clear (no filter: with the open event) goes out after it and answers
    // first: the held Apply is detached from the hold table, still pending.
    await page.evaluate(() => {
      const w = window as unknown as {
        __QRDB_MOCK_HOLDS__?: Record<string, { open: () => void }>;
        __QRDB_STALE_AUDIT__?: { open: () => void };
      };
      w.__QRDB_STALE_AUDIT__ = w.__QRDB_MOCK_HOLDS__?.["AuditBinding.Query"];
      delete w.__QRDB_MOCK_HOLDS__?.["AuditBinding.Query"];
    });
    await submitActorFilter(page, "");
    await expect(page.locator("table tbody tr")).toHaveCount(2, { timeout: LOAD_TIMEOUT });

    // The older Apply answers last, with the list that lacks the event.
    await page.evaluate(() => {
      const w = window as unknown as { __QRDB_STALE_AUDIT__?: { open: () => void } };
      if (w.__QRDB_STALE_AUDIT__ === undefined) throw new Error("the held Apply query was not found");
      w.__QRDB_STALE_AUDIT__.open();
    });
    // Let the late response settle before asserting nothing changed.
    await page.evaluate(() => new Promise((resolve) => setTimeout(resolve, 250)));

    // It is dropped: Clear's list stays and so does the sheet on its event.
    await expect(page.locator("table tbody tr")).toHaveCount(2);
    await expect(sheet.getByText("unseal on barrier")).toBeVisible();
    await expect(page).toHaveURL(/[?&]sheet=audit-/);
  });

  test("Back after a filter closed the open event sheet does not reopen it (#1824)", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/audit/);
    const listURL = page.url();

    await page.locator("table tbody tr").filter({ hasText: "admin" }).locator("td").first().click();
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeVisible();
    await expect(page).toHaveURL(/[?&]sheet=audit-/);

    // The filter drops the event, so the page closes its sheet.
    await submitActorFilter(page, "alice");
    await expect(page.locator("table tbody tr")).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeHidden();
    await expect(page).not.toHaveURL(/[?&]sheet=/);

    // That close replaced the sheet's history entry: Back once lands on the
    // list's URL with no sheet, not on the closed sheet ...
    await page.goBack();
    await expect(page).toHaveURL(listURL);
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeHidden();
    // ... and Back again leaves the audit page; a sheet entry that reopened
    // and closed again would keep Back on it.
    await page.goBack();
    await expect(page).not.toHaveURL(/audit/, { timeout: LOAD_TIMEOUT });
    await expect(page.getByRole("heading", { name: "Audit event", exact: true })).toBeHidden();
  });

  test("a failed refetch leaves the open event sheet (#1824)", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("table tbody tr").filter({ hasText: "admin" }).locator("td").first().click();
    const sheet = page.getByTestId("audit-event-sheet");
    await expect(sheet.getByText("unseal on barrier")).toBeVisible();

    // The refetch fails: its error toast shows, and the sheet stays open on
    // its event with the URL still naming it.
    await injectError(page, "AuditBinding.Query", "internal server error");
    await page.evaluate(() => {
      const form = document.querySelector<HTMLFormElement>('[data-testid="audit-filters"]');
      if (form === null) throw new Error("audit filter form not found");
      form.requestSubmit();
    });
    await expect(page.getByText("internal server error")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(sheet.getByText("unseal on barrier")).toBeVisible();
    await expect(page).toHaveURL(/[?&]sheet=audit-/);

    await clearError(page, "AuditBinding.Query");
  });

  test("refresh button reloads events", async ({ page }) => {
    await navigateToAuditLog(page);

    const main = page.locator("main");
    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });

    await main.getByRole("button", { name: "Refresh" }).click();

    await expect(main.getByText("admin").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(main.getByText("alice").first()).toBeVisible();
  });

  test("query error shows a friendly unavailable panel, not a raw error toast", async ({ page }) => {
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await injectError(page, "AuditBinding.Query", "audit not implemented");

    await page.locator("aside").getByText("Audit Log", { exact: true }).click();

    await expect(
      page.getByText("The audit log API is not available on this connection."),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.locator('[role="alert"].alert-error')).toHaveCount(0);

    await clearError(page, "AuditBinding.Query");
  });

  test("generic query error surfaces an error toast", async ({ page }) => {
    await navigateToAuditLog(page);

    await injectError(page, "AuditBinding.Query", "internal server error");
    await page.locator("main").getByRole("button", { name: "Refresh" }).click();

    await expect(page.getByText("internal server error")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await clearError(page, "AuditBinding.Query");
  });
});
