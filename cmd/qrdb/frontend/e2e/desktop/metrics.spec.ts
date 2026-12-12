// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Metrics page on the desktop tier: the families come from the embedded
 * server's registry through the real AdminBinding.Metrics, not from a fixed
 * exposition. The specs use families that server exports:
 *
 *   - go_goroutines (gauge), the Go collector's, always there;
 *   - qrdb_storage_sync_duration_seconds{backend} (histogram), the storage
 *     latency series of row storage-latency-observability, which the pebble
 *     store registers on its first sync. A write through the real
 *     KVBinding.Put makes the store sync before the specs read the page.
 *
 * The mocked copies of these specs (e2e/admin-metrics.spec.ts) stay: they
 * pin the page's rendering of a known exposition.
 */

import { expect, test, type Page } from "@playwright/test";
import { callBinding, gotoDesktop } from "./desktop-env.ts";

const SYNC_FAMILY = "qrdb_storage_sync_duration_seconds";
const LOAD_TIMEOUT = 15_000;

/** Writes one key through the real KV binding and waits for the sync series. */
async function ensureSyncSeries(page: Page): Promise<void> {
  await callBinding<void>(page, "KVBinding", "Put", "system", "desktop-e2e/metrics", "1");
  await expect
    .poll(async () => callBinding<string>(page, "AdminBinding", "Metrics"), {
      message: `AdminBinding.Metrics exports ${SYNC_FAMILY}`,
      timeout: 30_000,
    })
    .toContain(`# TYPE ${SYNC_FAMILY} histogram`);
}

async function gotoMetrics(page: Page): Promise<void> {
  await gotoDesktop(page, "#/");
  await ensureSyncSeries(page);
  await page.goto("/#/ops/metrics");
  await page.getByTestId("metrics-page").waitFor({ state: "visible", timeout: LOAD_TIMEOUT });
}

function familyRow(page: Page, name: string) {
  return page.getByTestId("metrics-table").locator("tbody tr", {
    has: page.locator(`[data-family="${name}"]`),
  });
}

test.describe("Metrics page (desktop tier, real AdminBinding.Metrics)", () => {
  test("lists the families the embedded server exports", async ({ page }) => {
    await gotoMetrics(page);

    const table = page.getByTestId("metrics-table");
    await expect(table).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("metrics-unavailable")).toHaveCount(0);

    await expect(familyRow(page, "go_goroutines")).toContainText("gauge");
    await expect(familyRow(page, SYNC_FAMILY)).toContainText("histogram");
  });

  test("filter narrows the families", async ({ page }) => {
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(familyRow(page, SYNC_FAMILY)).toBeVisible({ timeout: LOAD_TIMEOUT });
    const total = await rows.count();
    expect(total, "the real registry has more than one family").toBeGreaterThan(1);

    const filter = page.getByTestId("metrics-filter");
    await filter.fill("storage_sync_duration");
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("data-family", SYNC_FAMILY);

    await filter.fill("no-such-metric");
    await expect(rows).toHaveCount(0);
    await expect(page.getByTestId("metrics-empty")).toBeVisible();

    await filter.fill("");
    await expect(rows).not.toHaveCount(0);
  });

  test("a family's sheet shows its chart and samples", async ({ page }) => {
    await gotoMetrics(page);

    await page
      .getByTestId("metrics-family")
      .and(page.locator(`[data-family="${SYNC_FAMILY}"]`))
      .click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(new RegExp(`#/ops/metrics\\?sheet=${SYNC_FAMILY}$`));

    const sheet = page.getByTestId("metrics-sheet");
    await expect(sheet.getByTestId("metric-chart")).toBeVisible();
    const samples = sheet.getByTestId("metrics-samples");
    await expect(samples).toContainText(`${SYNC_FAMILY}_count`);
    await expect(samples).toContainText(`${SYNC_FAMILY}_bucket`);
    await expect(samples).toContainText('backend="pebble"');
  });
});
