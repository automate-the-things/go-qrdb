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

// E2E: per-database seal and unseal in the database detail view
// (DatabaseSealPanel) over the desktop DatabaseBinding mock: Seal confirms
// first, Unseal takes the passphrase and refuses a wrong one, a Shamir
// database offers Seal only, and a database with no barrier shows no panel.

import { test, expect, secondLaunchEmbeddedState, injectError, clearError } from "./fixtures/wails-mock.ts";
import type { MockState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

function database(name: string, mode: "passphrase" | "shamir" | null, status = "open"): MockState["databases"][number] {
  return {
    name,
    backend: "pebble",
    status,
    data_dir: `/var/lib/qrdb/${name}`,
    ...(mode === null ? {} : { barrier: { enabled: true, mode, sharesRequired: 2, sharesTotal: 2 } }),
  };
}

const state: MockState = {
  ...secondLaunchEmbeddedState,
  databases: [database("ledger", "passphrase"), database("vault", "shamir"), database("plain", null)],
  databaseBarrierInitializedAt: { ledger: "2026-01-01T00:00:00Z", vault: "2026-01-01T00:00:00Z" },
  databasePassphrases: { ledger: "correct horse battery" },
};

async function openDatabase(page: Page, name: string): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator('aside button[title="Databases"]').click();
  const main = page.locator("main");
  await expect(main.getByText(name, { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await main.getByText(name, { exact: true }).click();
  await expect(page.getByText("Database Info")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Admin - Database seal and unseal (desktop)", () => {
  test.use({ mockState: state });

  test("seals a passphrase database after confirmation, then unseals it with the passphrase", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed", { timeout: LOAD_TIMEOUT });

    // Seal confirms first; Cancel leaves the database unsealed.
    await panel.getByTestId("db-seal-btn").click();
    await expect(panel.getByTestId("db-seal-confirm")).toContainText('"ledger"');
    await panel.getByRole("button", { name: "Cancel" }).click();
    await expect(panel.getByTestId("db-seal-confirm")).toHaveCount(0);
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed");

    await panel.getByTestId("db-seal-btn").click();
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(page.getByText('Sealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).toContainText("sealed");
    await expect(panel.getByTestId("db-seal-state")).not.toContainText("unsealed");

    // Unseal needs the passphrase: the button stays disabled until one is typed.
    await expect(panel.getByTestId("db-unseal-btn")).toBeDisabled();
    await panel.getByTestId("db-unseal-secret").fill("correct horse battery");
    await panel.getByTestId("db-unseal-btn").click();
    await expect(page.getByText('Unsealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed");
    await expect(panel.getByTestId("db-seal-btn")).toBeVisible();
  });

  test("a wrong passphrase is refused and the database stays sealed", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("db-seal-panel");
    await panel.getByTestId("db-seal-btn").click({ timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(panel.getByTestId("db-unseal-secret")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await panel.getByTestId("db-unseal-secret").fill("wrong");
    await panel.getByTestId("db-unseal-btn").click();
    await expect(panel.getByTestId("db-seal-error")).toContainText("Unseal failed: seal: invalid passphrase", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("db-seal-error")).toContainText("Check the passphrase");
    await expect(panel.getByTestId("db-seal-state")).not.toContainText("unsealed");
  });

  test("a refused seal names what failed and leaves the database unsealed", async ({ page }) => {
    await openDatabase(page, "ledger");
    await injectError(page, "DatabaseBinding.Seal", "permission denied: databases:seal");
    const panel = page.getByTestId("db-seal-panel");
    await panel.getByTestId("db-seal-btn").click({ timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(panel.getByTestId("db-seal-error")).toContainText("Seal failed: permission denied: databases:seal", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed");
    await clearError(page, "DatabaseBinding.Seal");
  });

  test("a sealed Shamir database offers no passphrase unseal", async ({ page }) => {
    await openDatabase(page, "vault");
    const panel = page.getByTestId("db-seal-panel");
    await panel.getByTestId("db-seal-btn").click({ timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(panel.getByTestId("db-unseal-shamir")).toContainText("quorum of its share holders", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("db-unseal-secret")).toHaveCount(0);
  });

  test("a database with no barrier shows no seal panel", async ({ page }) => {
    await openDatabase(page, "plain");
    await expect(page.getByTestId("db-seal-panel")).toHaveCount(0);
  });
});
