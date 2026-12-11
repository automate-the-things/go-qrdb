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
 * Tenant description and metadata on the desktop (row webui-tenant-metadata,
 * #1890): the tenant detail shows and edits both fields through the
 * WailsClient over the mocked TenantBinding, and the Tenants list shows the
 * description as text.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  type MockState,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const state: MockState = {
  ...secondLaunchEmbeddedState,
  tenants: [
    {
      id: "acme",
      name: "Acme Corp",
      quotas: null,
      description: "Billing tenant",
      metadata: { region: "eu-west", costCenter: "cc-1" },
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
    },
    {
      id: "plain",
      name: "Plain Corp",
      quotas: null,
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
    },
    {
      id: "markup",
      name: "Markup Corp",
      quotas: null,
      description: "<b>x</b>",
      created_at: "2026-01-01T00:00:00Z",
      updated_at: "2026-01-01T00:00:00Z",
    },
  ],
};

test.use({ mockState: state });

/** Opens the Tenants admin section. */
async function navigateToTenants(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.locator("aside").getByText("Tenants").click();
  await expect(page.locator(".breadcrumbs").getByText("Tenants")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Opens one tenant's detail view from the list. */
async function openTenant(page: Page, name: string): Promise<void> {
  await navigateToTenants(page);
  await page.locator("main tr").filter({ hasText: name }).first().click();
  await expect(page.locator("h2").filter({ hasText: "Tenant Quotas" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.getByTestId("tenant-description")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Records every TenantBinding.Update argument list in window.__tenantUpdates. */
async function recordUpdates(page: Page): Promise<void> {
  await page.evaluate(() => {
    const w = window as unknown as Record<string, unknown>;
    const calls: unknown[][] = [];
    w.__tenantUpdates = calls;
    const go = w.go as {
      main: { TenantBinding: { Update: (...args: unknown[]) => Promise<unknown> } };
    };
    const orig = go.main.TenantBinding.Update.bind(go.main.TenantBinding);
    go.main.TenantBinding.Update = async (...args: unknown[]) => {
      calls.push(JSON.parse(JSON.stringify(args)) as unknown[]);
      return orig(...args);
    };
  });
}

/** The recorded TenantBinding.Update calls. */
async function recordedUpdates(page: Page): Promise<unknown[][]> {
  return page.evaluate(
    () => (window as unknown as Record<string, unknown>).__tenantUpdates as unknown[][],
  );
}

/** The mock's stored tenant record. */
async function storedTenant(page: Page, id: string): Promise<Record<string, unknown>> {
  return page.evaluate((tid) => {
    const s = (window as unknown as Record<string, unknown>).__QRDB_MOCK_STATE__ as {
      tenants: Array<Record<string, unknown>>;
    };
    return { ...s.tenants.find((t) => t.id === tid) };
  }, id);
}

function saveButton(page: Page) {
  return page.locator("main").getByTestId("tenant-info-save");
}

test.describe("Admin - Tenant description and metadata (desktop)", () => {
  test("detail shows description and metadata", async ({ page }) => {
    await openTenant(page, "Acme Corp");

    await expect(page.getByTestId("tenant-description")).toHaveText("Billing tenant");
    const table = page.getByTestId("tenant-metadata-table");
    await expect(table).toBeVisible();
    // Sorted by key, keys exactly as stored (no case conversion).
    const rows = table.locator("tbody tr");
    await expect(rows).toHaveCount(2);
    await expect(rows.nth(0)).toContainText("costCenter");
    await expect(rows.nth(0)).toContainText("cc-1");
    await expect(rows.nth(1)).toContainText("region");
    await expect(rows.nth(1)).toContainText("eu-west");
    await expect(page.getByTestId("tenant-metadata-empty")).toHaveCount(0);

    // The edit form starts from the same values.
    await expect(page.getByTestId("tenant-description-input")).toHaveValue("Billing tenant");
    await expect(page.getByTestId("tenant-metadata-key-0")).toHaveValue("costCenter");
    await expect(page.getByTestId("tenant-metadata-value-1")).toHaveValue("eu-west");
  });

  test("detail shows empty states when both are absent", async ({ page }) => {
    await openTenant(page, "Plain Corp");

    await expect(page.getByTestId("tenant-description")).toHaveText("No description");
    await expect(page.getByTestId("tenant-metadata-empty")).toHaveText("No metadata");
    await expect(page.getByTestId("tenant-metadata-table")).toHaveCount(0);
    await expect(page.getByTestId("tenant-description-input")).toHaveValue("");
    await expect(page.getByTestId("tenant-metadata-row-0")).toHaveCount(0);
  });

  test("edit description and metadata saves through the desktop binding", async ({ page }) => {
    await openTenant(page, "Plain Corp");
    await recordUpdates(page);

    await page.getByTestId("tenant-description-input").fill("Payments team");
    await page.getByTestId("tenant-metadata-add").click();
    await page.getByTestId("tenant-metadata-key-0").fill("cost_center");
    await page.getByTestId("tenant-metadata-value-0").fill("cc-9");
    await page.getByTestId("tenant-metadata-add").click();
    await page.getByTestId("tenant-metadata-key-1").fill("owner");
    await page.getByTestId("tenant-metadata-value-1").fill("ops");
    await saveButton(page).click();

    const alert = page.locator('[role="alert"]');
    await expect(alert).toContainText('Tenant "plain" updated.', { timeout: LOAD_TIMEOUT });

    const calls = await recordedUpdates(page);
    expect(calls).toHaveLength(1);
    expect(calls[0][0]).toBe("plain");
    expect(calls[0][1]).toMatchObject({
      description: "Payments team",
      metadata: { cost_center: "cc-9", owner: "ops" },
    });

    await expect(page.getByTestId("tenant-description")).toHaveText("Payments team");
    const rows = page.getByTestId("tenant-metadata-table").locator("tbody tr");
    await expect(rows).toHaveCount(2);
    await expect(rows.nth(0)).toContainText("cost_center");
    await expect(page.getByTestId("tenant-description-input")).toHaveValue("Payments team");
    await expect(page.getByTestId("tenant-metadata-key-1")).toHaveValue("owner");

    const stored = await storedTenant(page, "plain");
    expect(stored.description).toBe("Payments team");
    expect(stored.metadata).toEqual({ cost_center: "cc-9", owner: "ops" });
  });

  test("clearing description and every entry sends the clear and shows empty states", async ({
    page,
  }) => {
    await openTenant(page, "Acme Corp");
    await recordUpdates(page);

    await page.getByTestId("tenant-description-input").fill("");
    await page.getByTestId("tenant-metadata-remove-1").click();
    await page.getByTestId("tenant-metadata-remove-0").click();
    await expect(page.getByTestId("tenant-metadata-row-0")).toHaveCount(0);
    await saveButton(page).click();

    await expect(page.locator('[role="alert"]')).toContainText('Tenant "acme" updated.', {
      timeout: LOAD_TIMEOUT,
    });
    const calls = await recordedUpdates(page);
    expect(calls).toHaveLength(1);
    const sent = calls[0][1] as Record<string, unknown>;
    expect(sent.description).toBe("");
    expect(sent.metadata).toEqual({});

    await expect(page.getByTestId("tenant-description")).toHaveText("No description");
    await expect(page.getByTestId("tenant-metadata-empty")).toHaveText("No metadata");
    const stored = await storedTenant(page, "acme");
    expect(stored).not.toHaveProperty("description");
    expect(stored).not.toHaveProperty("metadata");
  });

  test("rename alone does not send description or metadata", async ({ page }) => {
    await openTenant(page, "Acme Corp");
    await recordUpdates(page);

    await page.locator("main").getByLabel("Name", { exact: true }).fill("Acme Renamed");
    await saveButton(page).click();

    await expect(page.locator('[role="alert"]')).toContainText('Tenant "acme" updated.', {
      timeout: LOAD_TIMEOUT,
    });
    const calls = await recordedUpdates(page);
    expect(calls).toHaveLength(1);
    const sent = calls[0][1] as Record<string, unknown>;
    expect(sent.name).toBe("Acme Renamed");
    expect(sent).not.toHaveProperty("description");
    expect(sent).not.toHaveProperty("metadata");
    await expect(page.getByTestId("tenant-description")).toHaveText("Billing tenant");
  });

  test("a refused save shows the error and keeps the edits", async ({ page }) => {
    await openTenant(page, "Acme Corp");
    await injectError(page, "TenantBinding.Update", "metadata value exceeds 256 bytes");

    await page.getByTestId("tenant-description-input").fill("Rejected text");
    await page.getByTestId("tenant-metadata-value-0").fill("too-long");
    await saveButton(page).click();

    await expect(page.locator('[role="alert"]')).toContainText(
      "metadata value exceeds 256 bytes",
      { timeout: LOAD_TIMEOUT },
    );
    // The form keeps the edits; the Details card keeps the last server answer.
    await expect(page.getByTestId("tenant-description-input")).toHaveValue("Rejected text");
    await expect(page.getByTestId("tenant-metadata-value-0")).toHaveValue("too-long");
    await expect(page.getByTestId("tenant-description")).toHaveText("Billing tenant");
    await expect(page.getByTestId("tenant-metadata-table")).toContainText("cc-1");
  });

  test("an entry with an empty key keeps Save disabled", async ({ page }) => {
    await openTenant(page, "Plain Corp");

    await page.getByTestId("tenant-metadata-add").click();
    // An empty row is dropped, not an error.
    await expect(saveButton(page)).toBeEnabled();
    await page.getByTestId("tenant-metadata-value-0").fill("orphan");
    await expect(page.getByTestId("tenant-metadata-error")).toBeVisible();
    await expect(saveButton(page)).toBeDisabled();

    await page.getByTestId("tenant-metadata-key-0").fill("team");
    await expect(page.getByTestId("tenant-metadata-error")).toHaveCount(0);
    await expect(saveButton(page)).toBeEnabled();

    // A duplicate key is an error too.
    await page.getByTestId("tenant-metadata-add").click();
    await page.getByTestId("tenant-metadata-key-1").fill("team");
    await expect(page.getByTestId("tenant-metadata-error")).toBeVisible();
    await expect(saveButton(page)).toBeDisabled();
  });

  test("tenants list shows the description column, as text", async ({ page }) => {
    await navigateToTenants(page);
    const main = page.locator("main");

    await expect(main.locator("th").filter({ hasText: "Description" })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(main.locator("tr").filter({ hasText: "Acme Corp" })).toContainText(
      "Billing tenant",
    );
    const markupRow = main.locator("tr").filter({ hasText: "Markup Corp" });
    await expect(markupRow).toContainText("<b>x</b>");
    await expect(markupRow.locator("b")).toHaveCount(0);
  });
});
