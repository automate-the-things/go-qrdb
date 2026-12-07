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
 * Dashboard Metrics card (GET /metrics, Prometheus text exposition).
 *
 * Web mode: /metrics is routed with page.route() to a fixed exposition, so
 * the card's table, filter, expanded family, refresh and 500 error toast run
 * against the real RestClient parser. Desktop mode: the Wails binding has no
 * metrics, so the card says so.
 */

import type { Page, Route } from "@playwright/test";
import {
  webTest,
  expect,
  type WebMockState,
} from "./fixtures/web-mode-mock.ts";
import {
  test as desktopTest,
  secondLaunchEmbeddedState,
  injectError,
} from "./fixtures/wails-mock.ts";

/** Timeout for async DOM operations and app boot. */
const LOAD_TIMEOUT = 10_000;

const EXPOSITION = [
  "# HELP qrdb_requests_total Total REST requests.",
  "# TYPE qrdb_requests_total counter",
  'qrdb_requests_total{method="GET",path="/kv/\\"a\\""} 1027',
  'qrdb_requests_total{method="PUT",path="/kv"} 3',
  "# HELP qrdb_request_seconds Request latency.",
  "# TYPE qrdb_request_seconds histogram",
  'qrdb_request_seconds_bucket{le="0.1"} 5',
  'qrdb_request_seconds_bucket{le="+Inf"} 7',
  "qrdb_request_seconds_sum 0.25",
  "qrdb_request_seconds_count 7",
  "# HELP go_goroutines Number of goroutines that currently exist.",
  "# TYPE go_goroutines gauge",
  "go_goroutines 42",
  "",
].join("\n");

const webState: WebMockState = {
  sealStatus: {
    sealed: false,
    initialized: true,
    strategy: "none",
    hardware_backed: false,
    initialized_at: "2026-01-01T00:00:00Z",
  },
  databases: [{ name: "default", backend: "pebble", status: "open" }],
};

/** Routes /metrics; the handler decides each response. */
async function routeMetrics(
  page: Page,
  respond: (route: Route) => Promise<void>,
): Promise<void> {
  await page.route("**/metrics", (route) => respond(route));
}

function fulfillExposition(route: Route): Promise<void> {
  return route.fulfill({
    status: 200,
    contentType: "text/plain; version=0.0.4; charset=utf-8",
    body: EXPOSITION,
  });
}

async function gotoMetrics(page: Page): Promise<void> {
  await page.goto("/#/ops/metrics");
  await page.getByTestId("metrics-page").waitFor({
    state: "visible",
    timeout: LOAD_TIMEOUT,
  });
}

webTest.describe("Dashboard Metrics card (web mode)", () => {
  webTest.use({ webMockState: webState });

  webTest("lists metric families with type, help and sample count", async ({ page }) => {
    await routeMetrics(page, fulfillExposition);
    await gotoMetrics(page);

    const table = page.getByTestId("metrics-table");
    await expect(table).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByTestId("metrics-family")).toHaveCount(3);

    const requests = table.locator("tbody tr", {
      has: page.locator('[data-family="qrdb_requests_total"]'),
    });
    await expect(requests).toContainText("counter");
    await expect(requests).toContainText("Total REST requests.");
    await expect(requests.locator("td").nth(2)).toHaveText("2");

    const histogram = table.locator("tbody tr", {
      has: page.locator('[data-family="qrdb_request_seconds"]'),
    });
    await expect(histogram).toContainText("histogram");
    await expect(histogram.locator("td").nth(2)).toHaveText("4");
  });

  webTest("filter narrows the families by name, type or help", async ({ page }) => {
    await routeMetrics(page, fulfillExposition);
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(rows).toHaveCount(3, { timeout: LOAD_TIMEOUT });

    const filter = page.getByTestId("metrics-filter");
    await filter.fill("goroutines");
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("data-family", "go_goroutines");

    await filter.fill("histogram");
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("data-family", "qrdb_request_seconds");

    await filter.fill("no-such-metric");
    await expect(rows).toHaveCount(0);
    await expect(page.getByTestId("metrics-empty")).toBeVisible();

    await filter.fill("");
    await expect(rows).toHaveCount(3);
  });

  webTest("a family's sheet shows its samples and has a deep link", async ({ page }) => {
    await routeMetrics(page, fulfillExposition);
    await gotoMetrics(page);

    await page.getByTestId("metrics-family").and(page.locator('[data-family="qrdb_request_seconds"]')).click();
    await expect(page).toHaveURL(/#\/ops\/metrics\?sheet=qrdb_request_seconds$/);

    const sheet = page.getByTestId("metrics-sheet");
    const samples = sheet.getByTestId("metrics-samples");
    await expect(samples.locator("tbody tr")).toHaveCount(4);
    await expect(samples).toContainText("qrdb_request_seconds_sum");
    await expect(samples).toContainText('le="+Inf"');
    await expect(samples).toContainText("0.25");
    await expect(sheet.getByTestId("metric-chart")).toBeVisible();

    await page.keyboard.press("Escape");
    await expect(page).toHaveURL(/#\/ops\/metrics$/);

    // The deep link opens the same sheet on a fresh load.
    await page.goto("/#/ops/metrics?sheet=qrdb_requests_total");
    await expect(page.getByTestId("metrics-samples")).toContainText('path="/kv/\\"a\\""', {
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByTestId("metrics-samples")).toContainText("1027");
  });

  webTest("refresh re-fetches /metrics", async ({ page }) => {
    let calls = 0;
    await routeMetrics(page, (route) => {
      calls++;
      const body =
        calls === 1
          ? EXPOSITION
          : "# TYPE qrdb_refreshed gauge\nqrdb_refreshed 1\n";
      return route.fulfill({ status: 200, contentType: "text/plain", body });
    });
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(rows).toHaveCount(3, { timeout: LOAD_TIMEOUT });

    await page.getByTestId("metrics-refresh").click();
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("data-family", "qrdb_refreshed");
  });

  webTest("a failed scrape after a good one shows its error and keeps the data", async ({
    page,
  }) => {
    let calls = 0;
    await routeMetrics(page, (route) => {
      calls++;
      if (calls === 1) {
        return route.fulfill({ status: 200, contentType: "text/plain", body: EXPOSITION });
      }
      return route.fulfill({ status: 500, contentType: "text/plain", body: "gatherer exploded" });
    });
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(rows).toHaveCount(3, { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("metrics-error")).toHaveCount(0);

    await page.getByTestId("metrics-refresh").click();
    const alert = page.getByTestId("metrics-error");
    await expect(alert).toContainText("Metrics did not load");
    await expect(alert).toContainText("last successful scrape");
    await expect(rows).toHaveCount(3);
  });

  webTest("a 500 from /metrics says what failed", async ({ page }) => {
    await routeMetrics(page, (route) =>
      route.fulfill({ status: 500, contentType: "text/plain", body: "gatherer exploded" }),
    );
    await gotoMetrics(page);

    await expect(page.getByTestId("metrics-error")).toContainText("Metrics did not load", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByTestId("metrics-table")).toHaveCount(0);
  });
});

desktopTest.describe("Dashboard Metrics card (desktop mode)", () => {
  desktopTest.use({ mockState: secondLaunchEmbeddedState });

  desktopTest("lists the families AdminBinding.Metrics answers", async ({ page }) => {
    await gotoMetrics(page);

    const table = page.getByTestId("metrics-table");
    await expect(table).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByTestId("metrics-family")).toHaveCount(3);
    await expect(page.getByTestId("metrics-unavailable")).toHaveCount(0);

    const proposals = table.locator("tbody tr", {
      has: page.locator('[data-family="qrdb_raft_proposals_total"]'),
    });
    await expect(proposals).toContainText("counter");
    await expect(proposals).toContainText("Raft proposals.");
    await expect(proposals.locator("td").nth(2)).toHaveText("2");
  });

  desktopTest("filter narrows the families", async ({ page }) => {
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(rows).toHaveCount(3, { timeout: LOAD_TIMEOUT });

    await page.getByTestId("metrics-filter").fill("histogram");
    await expect(rows).toHaveCount(1);
    await expect(rows.first()).toHaveAttribute("data-family", "qrdb_request_seconds");
  });

  desktopTest("a family's sheet shows its chart and samples", async ({ page }) => {
    await gotoMetrics(page);

    await page
      .getByTestId("metrics-family")
      .and(page.locator('[data-family="qrdb_request_seconds"]'))
      .click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/#\/ops\/metrics\?sheet=qrdb_request_seconds$/);

    const sheet = page.getByTestId("metrics-sheet");
    await expect(sheet.getByTestId("metric-chart")).toBeVisible();
    const samples = sheet.getByTestId("metrics-samples");
    await expect(samples.locator("tbody tr")).toHaveCount(4);
    await expect(samples).toContainText("qrdb_request_seconds_sum");
    await expect(samples).toContainText("0.25");
  });

  desktopTest("a refused scrape shows its error and keeps the last table", async ({ page }) => {
    await gotoMetrics(page);

    const rows = page.getByTestId("metrics-family");
    await expect(rows).toHaveCount(3, { timeout: LOAD_TIMEOUT });

    await injectError(page, "AdminBinding.Metrics", "embedded server is not running");
    await page.getByTestId("metrics-refresh").click();
    const alert = page.getByTestId("metrics-error");
    await expect(alert).toContainText("Metrics did not load");
    await expect(alert).toContainText("embedded server is not running");
    await expect(alert).toContainText("last successful scrape");
    await expect(rows).toHaveCount(3);
    await expect(page.getByTestId("metrics-unavailable")).toHaveCount(0);
  });
});
