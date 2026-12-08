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

// E2E: per-database seal and unseal on the database page
// (?sheet=database-<name>, DatabaseSealControls) over the desktop
// DatabaseBinding mock: Seal confirms first, Unseal takes the passphrase and
// refuses a wrong one, a Shamir database offers neither (its holders' quorum
// seals and unseals it), a seal that fails after sealing shows the database
// sealed, a failed re-read of the state is shown in place of a stale state,
// the Database info status follows the seal section, and a database with no
// barrier shows no seal section.

import { test, expect, secondLaunchEmbeddedState, injectError, clearError, gotoAndWaitForApp } from "./fixtures/wails-mock.ts";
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
  await gotoAndWaitForApp(page);
  await page.goto(`/#/databases?sheet=database-${name}`);
  await expect(page.getByTestId("database-detail")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Admin - Database seal and unseal (desktop)", () => {
  test.use({ mockState: state });

  test("seals a passphrase database after confirmation, then unseals it with the passphrase", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });

    // Seal confirms first; Cancel leaves the database unsealed.
    await panel.getByTestId("database-seal-button").click();
    await expect(page.getByTestId("database-seal-confirm")).toContainText('"ledger"');
    await page.getByTestId("database-seal-confirm-cancel").click();
    await expect(page.getByTestId("database-seal-confirm")).toBeHidden();
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed");

    await panel.getByTestId("database-seal-button").click();
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(page.getByText('Sealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-state")).toContainText("Sealed");
    await expect(panel.getByTestId("database-seal-state")).not.toContainText("Unsealed");

    // Unseal needs the passphrase: the button stays disabled until one is typed.
    await expect(panel.getByTestId("database-unseal-button")).toBeDisabled();
    await panel.getByTestId("database-unseal-passphrase").fill("correct horse battery");
    await panel.getByTestId("database-unseal-button").click();
    await expect(page.getByText('Unsealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed");
    await expect(panel.getByTestId("database-seal-button")).toBeVisible();
  });

  test("a wrong passphrase is refused and the database stays sealed", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("database-seal");
    await panel.getByTestId("database-seal-button").click({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(panel.getByTestId("database-unseal-passphrase")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await panel.getByTestId("database-unseal-passphrase").fill("wrong");
    await panel.getByTestId("database-unseal-button").click();
    await expect(panel.getByTestId("database-seal-error")).toContainText("Unseal failed: seal: invalid passphrase", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("database-seal-error")).toContainText("Check the passphrase");
    await expect(panel.getByTestId("database-seal-state")).not.toContainText("Unsealed");
  });

  test("a refused seal names what failed and leaves the database unsealed", async ({ page }) => {
    await openDatabase(page, "ledger");
    await injectError(page, "DatabaseBinding.Seal", "permission denied: databases:seal");
    const panel = page.getByTestId("database-seal");
    await panel.getByTestId("database-seal-button").click({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(panel.getByTestId("database-seal-error")).toContainText("Seal failed: permission denied: databases:seal", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed");
    await clearError(page, "DatabaseBinding.Seal");
  });

  test("a failed re-read after a seal is shown, not a stale state", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });

    // The seal succeeds; the re-read of the barrier state after it fails.
    await injectError(page, "DatabaseBinding.BarrierStatus", "barrier status unavailable");
    await panel.getByTestId("database-seal-button").click();
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(page.getByText('Sealed database "ledger"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-refresh-error")).toContainText("barrier status unavailable", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("database-seal-refresh-error")).toContainText("unknown");
    // The "Unsealed" read before the seal is not shown as current, and no
    // action is offered on it.
    await expect(panel.getByTestId("database-seal-state")).toHaveCount(0);
    await expect(panel.getByTestId("database-seal-button")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-button")).toHaveCount(0);

    // Retry reads the state again once the barrier answers.
    await clearError(page, "DatabaseBinding.BarrierStatus");
    await panel.getByTestId("database-seal-refresh-retry").click();
    await expect(panel.getByTestId("database-seal-state")).toContainText("Sealed", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-state")).not.toContainText("Unsealed");
    await expect(panel.getByTestId("database-seal-refresh-error")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-button")).toBeVisible();
  });

  test("a Shamir database offers no single-caller Seal or Unseal and names the holder quorum", async ({ page }) => {
    await openDatabase(page, "vault");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-shamir")).toContainText("quorum of its share holders");
    await expect(panel.getByTestId("database-seal-shamir")).toContainText("op seal");
    await expect(panel.getByTestId("database-seal-button")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-passphrase")).toHaveCount(0);
  });

  test("a sealed Shamir database offers no passphrase unseal", async ({ page }) => {
    await openDatabase(page, "vault-sealed");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Sealed", { timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-shamir")).toContainText("op unseal");
    await expect(panel.getByTestId("database-unseal-passphrase")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-button")).toHaveCount(0);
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
    await expect(page.getByTestId("database-seal-state")).toContainText("Unsealed");
  });

  test("a seal that fails after the barrier sealed shows the database sealed", async ({ page }) => {
    await openDatabase(page, "drain");
    const panel = page.getByTestId("database-seal");
    await panel.getByTestId("database-seal-button").click({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(panel.getByTestId("database-seal-error")).toContainText("Seal failed: qrdb/seal/quiesce", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel.getByTestId("database-seal-state")).not.toContainText("Unsealed");
    await expect(panel.getByTestId("database-seal-button")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-button")).toBeVisible();
    await expect(page.getByTestId("db-info-status")).toContainText("sealed");
  });

  test("seal and unseal keep the Database info status in step with the seal section", async ({ page }) => {
    await openDatabase(page, "ledger");
    const panel = page.getByTestId("database-seal");
    await expect(page.getByTestId("db-info-status")).toContainText("open", { timeout: LOAD_TIMEOUT });
    await panel.getByTestId("database-seal-button").click();
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(page.getByTestId("db-info-status")).toContainText("sealed", { timeout: LOAD_TIMEOUT });
    await panel.getByTestId("database-unseal-passphrase").fill("correct horse battery");
    await panel.getByTestId("database-unseal-button").click();
    await expect(page.getByTestId("db-info-status")).toContainText("open", { timeout: LOAD_TIMEOUT });
  });

  test("a registered device strategy that needs no secret seals and unseals with empty credentials", async ({
    page,
  }) => {
    await openDatabase(page, "hsm");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
    await expect(panel).toContainText("device-held");
    await panel.getByTestId("database-seal-button").click();
    await expect(page.getByTestId("database-seal-confirm")).not.toContainText("passphrase");
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(page.getByText('Sealed database "hsm"')).toBeVisible({ timeout: LOAD_TIMEOUT });

    // No passphrase field, and Unseal is enabled with no secret typed.
    await expect(panel.getByTestId("database-unseal-passphrase")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-button")).toBeEnabled();
    await panel.getByTestId("database-unseal-button").click();
    await expect(page.getByText('Unsealed database "hsm"')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(panel.getByTestId("database-seal-state")).toContainText("Unsealed");
    await expect(page.getByTestId("db-info-status")).toContainText("open");
  });

  test("an uninitialized Shamir database shows custody guidance, not a credential-free unseal", async ({ page }) => {
    await openDatabase(page, "pending-vault");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-state")).toContainText("Sealed", { timeout: LOAD_TIMEOUT });
    await expect(panel).toContainText("Strategy: shamir");
    await expect(panel).not.toContainText("Strategy: none");
    await expect(panel.getByTestId("database-seal-uninitialized")).toContainText("custody is not initialized");
    await expect(panel.getByTestId("database-seal-uninitialized")).toContainText("share holders");
    await expect(panel.getByTestId("database-unseal-button")).toHaveCount(0);
    await expect(panel.getByTestId("database-unseal-passphrase")).toHaveCount(0);
    await expect(panel.getByTestId("database-seal-button")).toHaveCount(0);
  });

  test("an uninitialized passphrase database offers no seal or unseal", async ({ page }) => {
    await openDatabase(page, "pending-ledger");
    const panel = page.getByTestId("database-seal");
    await expect(panel.getByTestId("database-seal-uninitialized")).toContainText("not initialized", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(panel).toContainText("Strategy: passphrase");
    await expect(panel.getByTestId("database-unseal-button")).toHaveCount(0);
    await expect(panel.getByTestId("database-seal-button")).toHaveCount(0);
  });

  test("a database with no barrier shows no seal section", async ({ page }) => {
    await openDatabase(page, "plain");
    await expect(page.getByTestId("database-info")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("database-seal")).toHaveCount(0);
  });
});
