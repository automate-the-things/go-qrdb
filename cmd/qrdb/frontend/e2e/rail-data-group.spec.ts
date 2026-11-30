/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * The rail's Data group (a server's databases) shows whenever the server is
 * connected: a role refused the Home page (the dashboard probe, GET /status)
 * still reaches its databases from the rail (#1824).
 */
import type { Page } from "@playwright/test";
import { expect } from "@playwright/test";
import { webTest, injectWebRestMock, type WebMockState } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

const state: WebMockState = {
  sealStatus: { sealed: false, initialized: false, strategy: "none", hardware_backed: false },
  databases: [{ name: "default", backend: "pebble", status: "open" }],
};

// The dashboard probe's route: exactly /status, not /seal/status.
const STATUS_ROUTE = /^https?:\/\/[^/]+\/status(\?.*)?$/;

// The read route of every other admin view.
const otherRoutes = [
  "**/admin/topology",
  "**/v1/tenants/list",
  "**/peers",
  "**/v1/rebalance/report",
  "**/users/list**",
  "**/roles/list**",
  "**/groups/list**",
  "**/v1/volume-pools/list",
  "**/certs/list**",
  "**/v1/credentials",
  "**/v1/backups/list",
  "**/v1/audit/events**",
];

async function refuse(page: Page, pattern: string | RegExp): Promise<void> {
  await page.route(pattern, (route) =>
    route.fulfill({ status: 403, contentType: "application/json", body: '{"error":"forbidden"}' }),
  );
}

webTest.describe("Rail - Data group", () => {
  webTest("shows the databases without the Home permission", async ({ page }) => {
    await injectWebRestMock(page, state);
    await refuse(page, STATUS_ROUTE);
    await page.goto("/");
    const aside = page.locator("aside");
    const data = aside.getByRole("group", { name: "Data", exact: true });
    await expect(data).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Users", { exact: true })).toBeVisible();
    await expect(aside.getByRole("group", { name: "Home", exact: true })).toHaveCount(0);
    await expect(aside.getByRole("button", { name: "Home", exact: true })).toHaveCount(0);

    // The database page's first reads.
    await page.route("**/kv/scan**", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ kvs: [], more: false }) }),
    );
    await page.route("**/kv/revision**", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ revision: 1 }) }),
    );
    const db = data.getByRole("button", { name: "default", exact: true });
    await db.click();
    await expect(db).toHaveAttribute("aria-current", "page");
  });

  webTest("shows one Data group, after Home", async ({ page }) => {
    await injectWebRestMock(page, state);
    await page.goto("/");
    const aside = page.locator("aside");
    await expect(aside.getByRole("group", { name: "Data", exact: true })).toHaveCount(1, {
      timeout: LOAD_TIMEOUT,
    });
    await expect(aside.getByRole("group", { name: "Home", exact: true })).toBeVisible();
    const labels = await aside.getByRole("group").evaluateAll((els) =>
      els.map((el) => el.getAttribute("aria-label")),
    );
    expect(labels.indexOf("Data")).toBe(labels.indexOf("Home") + 1);
  });

  webTest("shows the databases with every admin view refused", async ({ page }) => {
    await injectWebRestMock(page, state);
    await refuse(page, STATUS_ROUTE);
    for (const pattern of otherRoutes) await refuse(page, pattern);
    await page.goto("/");
    const data = page.locator("aside").getByRole("group", { name: "Data", exact: true });
    await expect(data).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(data.getByRole("button", { name: "default", exact: true })).toBeVisible();
  });
});
