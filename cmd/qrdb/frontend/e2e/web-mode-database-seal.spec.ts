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
 * Web-mode (RestClient) mocked-tier coverage for per-database seal and
 * unseal in the database detail view (DatabaseSealPanel): the browser POSTs
 * /v1/databases/{name}/seal with no body and /v1/databases/{name}/unseal
 * with `{"secret": <passphrase as typed>}`, each answered 204, and re-reads
 * GET /v1/databases/{name}/barrier/status after each.
 */

import { webTest as test, expect, type WebMockState } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;
const PASSPHRASE = "correct horse battery";

const state: WebMockState = {
  sealStatus: {
    sealed: false,
    initialized: true,
    strategy: "passphrase",
    hardware_backed: false,
    initialized_at: "2026-01-01T00:00:00Z",
  },
  databases: [{ name: "ledger", backend: "pebble", status: "open" }],
};

interface Calls {
  seal: number;
  unsealBodies: unknown[];
}

/** Serves the "ledger" database, its barrier status, seal and unseal. */
async function routeLedger(page: Page): Promise<Calls> {
  let sealed = false;
  const calls: Calls = { seal: 0, unsealBodies: [] };
  await page.route(/\/v1\/databases\/ledger(\/.*)?$/, (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    const json = (body: unknown): void => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
    };
    if (req.method() === "POST" && path.endsWith("/seal")) {
      calls.seal += 1;
      sealed = true;
      void route.fulfill({ status: 204 });
      return;
    }
    if (req.method() === "POST" && path.endsWith("/unseal")) {
      const body = req.postDataJSON() as { secret?: string };
      calls.unsealBodies.push(body);
      if (body.secret !== PASSPHRASE) {
        void route.fulfill({
          status: 401,
          contentType: "application/json",
          body: JSON.stringify({ error: "seal: invalid passphrase" }),
        });
        return;
      }
      sealed = false;
      void route.fulfill({ status: 204 });
      return;
    }
    if (path.endsWith("/barrier/status")) {
      json({ sealed, strategy: "passphrase", hardware_backed: false, initialized_at: "2026-01-01T00:00:00Z" });
      return;
    }
    json({
      name: "ledger",
      backend: "pebble",
      status: sealed ? "sealed" : "open",
      data_dir: "/var/lib/qrdb/ledger",
      barrier: { enabled: true, mode: "passphrase" },
    });
  });
  return calls;
}

async function openLedger(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator('aside button[title="Databases"]').click();
  const main = page.locator("main");
  await expect(main.getByText("ledger", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await main.getByText("ledger", { exact: true }).click();
  await expect(page.getByTestId("db-seal-panel")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Web mode - database seal and unseal", () => {
  test.use({ webMockState: state });

  test("seals after confirmation, refuses a wrong passphrase, unseals with the right one", async ({ page }) => {
    const calls = await routeLedger(page);
    await openLedger(page);
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed", { timeout: LOAD_TIMEOUT });

    await panel.getByTestId("db-seal-btn").click();
    expect(calls.seal).toBe(0);
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(page.getByText('Sealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).not.toContainText("unsealed");
    expect(calls.seal).toBe(1);

    await panel.getByTestId("db-unseal-secret").fill("wrong");
    await panel.getByTestId("db-unseal-btn").click();
    await expect(panel.getByTestId("db-seal-error")).toContainText("invalid passphrase", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).not.toContainText("unsealed");

    await panel.getByTestId("db-unseal-secret").fill(PASSPHRASE);
    await panel.getByTestId("db-unseal-btn").click();
    await expect(page.getByText('Unsealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed");
    expect(calls.unsealBodies).toEqual([{ secret: "wrong" }, { secret: PASSPHRASE }]);
  });
});
