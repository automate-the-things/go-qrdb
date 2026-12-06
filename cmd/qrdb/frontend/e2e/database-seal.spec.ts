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
// database offers neither (its holders' quorum seals and unseals it), a seal
// that fails after sealing shows the database sealed, the Database Info
// status follows the panel, and a database with no barrier shows no panel.

import { test, expect, secondLaunchEmbeddedState, injectError, clearError } from "./fixtures/wails-mock.ts";
import type { MockState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

function database(name: string, mode: "passphrase" | "shamir" | "device-held" | null, status = "open"): MockState["databases"][number] {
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
  databases: [
    database("ledger", "passphrase"),
    database("vault", "shamir"),
    database("vault-sealed", "shamir", "sealed"),
    database("drain", "passphrase"),
    database("plain", null),
    database("hsm", "device-held"),
    // Left pending by the wizard's "Finish later": sealed, and never
    // initialized (no entry in databaseBarrierInitializedAt), so its barrier
    // reports an empty strategy and no initialization time.
    database("pending-vault", "shamir", "sealed"),
    database("pending-ledger", "passphrase", "sealed"),
  ],
  databaseBarrierInitializedAt: {
    ledger: "2026-01-01T00:00:00Z",
    vault: "2026-01-01T00:00:00Z",
    "vault-sealed": "2026-01-01T00:00:00Z",
    drain: "2026-01-01T00:00:00Z",
    hsm: "2026-01-01T00:00:00Z",
  },
  // hsm's registered device strategy holds its key: it unseals only with
  // empty credentials, so any typed secret is refused.
  databasePassphrases: { ledger: "correct horse battery", hsm: "" },
  databaseSealDrainTimeout: ["drain"],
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

  test("a Shamir database offers no single-caller Seal or Unseal and names the holder quorum", async ({ page }) => {
    await openDatabase(page, "vault");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-shamir")).toContainText("quorum of its share holders");
    await expect(panel.getByTestId("db-seal-shamir")).toContainText("op seal");
    await expect(panel.getByTestId("db-seal-btn")).toHaveCount(0);
    await expect(panel.getByTestId("db-unseal-secret")).toHaveCount(0);
  });

  test("a sealed Shamir database offers no passphrase unseal", async ({ page }) => {
    await openDatabase(page, "vault-sealed");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("sealed", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-shamir")).toContainText("op unseal");
    await expect(panel.getByTestId("db-unseal-secret")).toHaveCount(0);
    await expect(panel.getByTestId("db-unseal-btn")).toHaveCount(0);
  });

  test("the desktop binding refuses a single caller's Shamir seal and unseal", async ({ page }) => {
    await openDatabase(page, "vault");
    const refused = await page.evaluate(async () => {
      const binding = (
        window as unknown as {
          go: { main: { DatabaseBinding: { Seal: (n: string) => Promise<void>; Unseal: (n: string, s: string) => Promise<void> } } };
        }
      ).go.main.DatabaseBinding;
      const out: string[] = [];
      for (const call of [() => binding.Seal("vault"), () => binding.Unseal("vault-sealed", "x")]) {
        try {
          await call();
          out.push("accepted");
        } catch (err: unknown) {
          out.push(err instanceof Error ? err.message : String(err));
        }
      }
      return out;
    });
    expect(refused[0]).toContain("shamir barrier requires a seal quorum of share holders");
    expect(refused[1]).toContain("quorum of its share holders");
    await expect(page.getByTestId("db-seal-state")).toContainText("unsealed");
  });

  test("a seal that fails after the barrier sealed shows the database sealed", async ({ page }) => {
    await openDatabase(page, "drain");
    const panel = page.getByTestId("db-seal-panel");
    await panel.getByTestId("db-seal-btn").click({ timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(panel.getByTestId("db-seal-error")).toContainText("Seal failed: qrdb/seal/quiesce", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("db-seal-state")).not.toContainText("unsealed");
    await expect(panel.getByTestId("db-seal-btn")).toHaveCount(0);
    await expect(panel.getByTestId("db-unseal-btn")).toBeVisible();
    await expect(page.getByTestId("db-info-status")).toContainText("sealed");
  });

  test("seal and unseal keep the Database Info status in step with the panel", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("db-seal-panel");
    await expect(page.getByTestId("db-info-status")).toContainText("open", { timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-seal-btn").click();
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(page.getByTestId("db-info-status")).toContainText("sealed", { timeout: LOAD_TIMEOUT });
    await panel.getByTestId("db-unseal-secret").fill("correct horse battery");
    await panel.getByTestId("db-unseal-btn").click();
    await expect(page.getByTestId("db-info-status")).toContainText("open", { timeout: LOAD_TIMEOUT });
  });

  test("a registered device strategy that needs no secret seals and unseals with empty credentials", async ({
    page,
  }) => {
    await openDatabase(page, "hsm");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed", { timeout: LOAD_TIMEOUT });
    await expect(panel).toContainText("device-held");
    await panel.getByTestId("db-seal-btn").click();
    await expect(panel.getByTestId("db-seal-confirm")).not.toContainText("passphrase");
    await panel.getByTestId("db-seal-confirm-btn").click();
    await expect(page.getByText('Sealed database "hsm"')).toBeVisible({ timeout: LOAD_TIMEOUT });

    // No passphrase field, and Unseal is enabled with no secret typed.
    await expect(panel.getByTestId("db-unseal-secret")).toHaveCount(0);
    await expect(panel.getByTestId("db-unseal-btn")).toBeEnabled();
    await panel.getByTestId("db-unseal-btn").click();
    await expect(page.getByText('Unsealed database "hsm"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("db-seal-state")).toContainText("unsealed");
    await expect(page.getByTestId("db-info-status")).toContainText("open");
  });

  test("an uninitialized Shamir database shows custody guidance, not a credential-free unseal", async ({ page }) => {
    await openDatabase(page, "pending-vault");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-state")).toContainText("sealed", { timeout: LOAD_TIMEOUT });
    await expect(panel).toContainText("Strategy: shamir");
    await expect(panel).not.toContainText("Strategy: none");
    await expect(panel.getByTestId("db-seal-uninitialized")).toContainText("custody is not initialized");
    await expect(panel.getByTestId("db-seal-uninitialized")).toContainText("share holders");
    await expect(panel.getByTestId("db-unseal-btn")).toHaveCount(0);
    await expect(panel.getByTestId("db-unseal-secret")).toHaveCount(0);
    await expect(panel.getByTestId("db-seal-btn")).toHaveCount(0);
  });

  test("an uninitialized passphrase database offers no seal or unseal", async ({ page }) => {
    await openDatabase(page, "pending-ledger");
    const panel = page.getByTestId("db-seal-panel");
    await expect(panel.getByTestId("db-seal-uninitialized")).toContainText("not initialized", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel).toContainText("Strategy: passphrase");
    await expect(panel.getByTestId("db-unseal-btn")).toHaveCount(0);
    await expect(panel.getByTestId("db-seal-btn")).toHaveCount(0);
  });

  test("a database with no barrier shows no seal panel", async ({ page }) => {
    await openDatabase(page, "plain");
    await expect(page.getByTestId("db-seal-panel")).toHaveCount(0);
  });
});
