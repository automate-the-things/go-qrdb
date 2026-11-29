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

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Mock state with rich AdminBinding responses
// ---------------------------------------------------------------------------

/**
 * Replaces the mock AdminBinding methods with ones returning realistic data.
 * It runs in the browser, so it must stay self-contained.
 */
function installAdminBindings(): void {
  const w = window as unknown as Record<string, unknown>;
  const go = w.go as {
    main: {
      AdminBinding: Record<
        string,
        (...args: unknown[]) => Promise<unknown>
      >;
    };
  };

  go.main.AdminBinding.Health = async () => ({
    status: "ok",
    isLeader: true,
  });

  go.main.AdminBinding.Status = async () => ({
    nodeId: 42,
    raftAddress: "10.0.0.1:63001",
    isLeader: true,
    leaderId: 42,
    shardCount: 3,
    isDraining: false,
  });

  go.main.AdminBinding.Capabilities = async () => ({
    kv: true,
    mvcc: true,
    transaction: true,
    batch: true,
    watch: true,
    lease: true,
    index: true,
    timeSeries: false,
    vector: false,
  });

  go.main.AdminBinding.Peers = async () => ({
    shards: [
      {
        shardId: 1,
        peers: [
          { replicaId: 1, address: "10.0.0.1:63001", isLeader: true },
          { replicaId: 2, address: "10.0.0.2:63001", isLeader: false },
        ],
      },
      {
        shardId: 2,
        peers: [
          { replicaId: 1, address: "10.0.0.1:63002", isLeader: false },
          { replicaId: 3, address: "10.0.0.3:63002", isLeader: true },
        ],
      },
    ],
  });
}

/**
 * Installs the realistic AdminBinding methods before the app's scripts run on
 * every later navigation, so the dashboard's first fetch already returns them.
 * Must be called before page.goto(); this init script runs after the mock's.
 */
async function overrideAdminBindingsOnLoad(page: Page): Promise<void> {
  await page.addInitScript(installAdminBindings);
}

/**
 * Installs the realistic AdminBinding methods on the already-loaded page. A
 * mounted view sees them only on its next fetch.
 */
// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to admin mode and waits for the Dashboard to load. */
async function navigateToDashboard(page: Page): Promise<void> {
  // Dashboard is the landing view, so its first fetch must see the overrides.
  await overrideAdminBindingsOnLoad(page);

  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}


// ---------------------------------------------------------------------------
// Dashboard Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Dashboard", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("shows health, run mode, node and address", async ({ page }) => {
    await navigateToDashboard(page);

    const summary = page.getByTestId("home-summary");
    await expect(summary.getByTestId("home-health")).toContainText("ok", {
      timeout: LOAD_TIMEOUT,
    });
    await expect(summary.getByTestId("home-mode")).toContainText("42");
    await expect(summary.getByTestId("home-mode")).toContainText("(leader)");
    await expect(summary.getByTestId("home-address")).toContainText("10.0.0.1:63001");
  });

  test("shows the shard count and drain state", async ({ page }) => {
    await navigateToDashboard(page);

    const shards = page.getByTestId("home-shards");
    await expect(shards).toContainText("3", { timeout: LOAD_TIMEOUT });
    await expect(shards).not.toContainText("draining");
  });

  test("shows the seal state", async ({ page }) => {
    await navigateToDashboard(page);

    await expect(page.getByTestId("home-seal")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("home-seal")).not.toContainText("Unknown");
  });

  test("lists the capabilities, with the disabled ones marked off", async ({ page }) => {
    await navigateToDashboard(page);

    const caps = page.getByTestId("home-capabilities");
    await expect(caps).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(caps.locator('[data-enabled="true"]', { hasText: "Key value" })).toBeVisible();
    await expect(caps.locator('[data-enabled="true"]', { hasText: "Transactions" })).toBeVisible();
    await expect(caps.locator('[data-enabled="true"]', { hasText: "Indexes" })).toBeVisible();
    await expect(caps.locator('[data-enabled="false"]', { hasText: "Time series (off)" })).toBeVisible();
    await expect(caps.locator('[data-enabled="false"]', { hasText: "Vectors (off)" })).toBeVisible();
  });

  test("needs your action is empty when nothing waits", async ({ page }) => {
    await navigateToDashboard(page);

    await expect(page.getByTestId("needs-action-empty")).toHaveText("Nothing needs your action.", {
      timeout: LOAD_TIMEOUT,
    });
  });

  test("needs your action lists pending users and failed backups", async ({ page }) => {
    await overrideAdminBindingsOnLoad(page);
    await page.addInitScript(() => {
      const w = window as unknown as {
        go: { main: Record<string, Record<string, (...args: unknown[]) => Promise<unknown>>> };
      };
      w.go.main.UserBinding!.List = async () => ({
        users: [
          { id: "u1", username: "ada", lifecycle: "pending" },
          { id: "u2", username: "bob", lifecycle: "active" },
        ],
        total: 2,
      });
      w.go.main.BackupBinding!.List = async () => ({
        backups: [{ id: "bk-7", status: "failed", errorMessage: "disk full" }],
      });
    });
    await page.goto("/");

    const items = page.getByTestId("needs-action-item");
    await expect(items).toHaveCount(2, { timeout: LOAD_TIMEOUT });
    const users = items.and(page.locator('[data-item="pending-users"]'));
    await expect(users).toContainText("Activate 1 pending user");
    await expect(users).toContainText("ada");
    await expect(items.and(page.locator('[data-item="failed-backups"]'))).toContainText(
      "Review 1 failed backup",
    );

    await users.click();
    await expect(page.getByTestId("home-page")).toHaveCount(0);
  });

  test("an unreachable node shows the error and a retry", async ({ page }) => {
    await overrideAdminBindingsOnLoad(page);
    await page.addInitScript(() => {
      const w = window as unknown as {
        go: { main: { AdminBinding: Record<string, (...args: unknown[]) => Promise<unknown>> } };
        __homeFail?: boolean;
      };
      w.__homeFail = true;
      const health = w.go.main.AdminBinding.Health!;
      w.go.main.AdminBinding.Health = async (...args: unknown[]) => {
        if (w.__homeFail) throw new Error("connection refused");
        return health(...args);
      };
    });
    await page.goto("/");

    const alert = page.getByTestId("home-error");
    await expect(alert).toContainText("The node did not answer", { timeout: LOAD_TIMEOUT });
    await expect(alert).toContainText("connection refused");

    await page.evaluate(() => {
      (window as unknown as { __homeFail?: boolean }).__homeFail = false;
    });
    await page.getByTestId("home-retry").click();

    await expect(page.getByTestId("home-error")).toHaveCount(0);
    await expect(page.getByTestId("home-health")).toContainText("ok", { timeout: LOAD_TIMEOUT });
  });
});

// The Cluster page has its own spec: e2e/admin-cluster.spec.ts.

// ---------------------------------------------------------------------------
// Seal Manager Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Seal Manager", () => {
  test.describe("unsealed initialized state", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        sealStatus: {
          sealed: false,
          initialized: true,
          sharesRequired: 2,
          sharesProvided: 0,
          sharesTotal: 3,
        },
      },
    });

    test("displays seal status stats", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.locator("aside").getByText("Seal Manager").click();

      const main = page.locator("main");

      // Should show Seal Status stat title
      await expect(
        main.locator(".stat-title", { hasText: "Seal Status" }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Should show Unsealed badge in main content
      await expect(main.locator(".badge-success").getByText("Unsealed")).toBeVisible();

      // Should show Initialized stat
      await expect(
        main.locator(".stat-title", { hasText: "Initialized" }),
      ).toBeVisible();

      // Should show Total Shares stat
      await expect(
        main.locator(".stat-title", { hasText: "Total Shares" }),
      ).toBeVisible();
    });
  });

  // Single-admin sealing only exists for non-shamir barriers: when
  // sharesRequired > 0 the Seal Manager shows the holder-quorum note
  // instead of the Seal button (a Shamir barrier refuses a single-admin
  // BarrierSeal; a quorum of its share holders seals it).
  test.describe("unsealed single-admin (non-shamir) state", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        sealStatus: {
          sealed: false,
          initialized: true,
          sharesRequired: 0,
          sharesProvided: 0,
          sharesTotal: 0,
          strategy: "passphrase",
        },
      },
    });

    test("shows seal button when unsealed", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.locator("aside").getByText("Seal Manager").click();

      const main = page.locator("main");

      // Should show the Seal section card
      await expect(
        main.locator(".card-title", { hasText: "Seal" }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Seal button should be available
      await expect(
        main.getByRole("button", { name: "Seal", exact: true }),
      ).toBeVisible();
    });

    test("seal button shows confirmation dialog", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.locator("aside").getByText("Seal Manager").click();

      const main = page.locator("main");

      // Click Seal
      await main
        .getByRole("button", { name: "Seal", exact: true })
        .click();

      // Confirmation should appear
      await expect(main.getByText("Are you sure?")).toBeVisible();
      await expect(
        main.getByRole("button", { name: "Confirm Seal" }),
      ).toBeVisible();
      await expect(
        main.getByRole("button", { name: "Cancel" }),
      ).toBeVisible();
    });

    test("seal cancel hides confirmation", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.locator("aside").getByText("Seal Manager").click();

      const main = page.locator("main");

      // Wait for the Seal card to render
      const sealCard = main.locator(".card", { hasText: /^Seal/ });
      await expect(sealCard).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Show confirmation
      await sealCard
        .getByRole("button", { name: "Seal", exact: true })
        .click();
      await expect(
        sealCard.getByRole("button", { name: "Confirm Seal" }),
      ).toBeVisible();

      // Cancel
      await sealCard.getByRole("button", { name: "Cancel" }).click();

      // Confirmation should hide
      await expect(
        sealCard.getByRole("button", { name: "Confirm Seal" }),
      ).not.toBeVisible();

      // The Seal button should reappear
      await expect(
        sealCard.getByRole("button", { name: "Seal", exact: true }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("seal error displays toast", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Inject seal error
      await injectError(page, "SealBinding.Seal", "seal operation failed");

      await page.locator("aside").getByText("Seal Manager").click();

      const main = page.locator("main");

      // Click Seal and confirm
      await main
        .getByRole("button", { name: "Seal", exact: true })
        .click();
      await main.getByRole("button", { name: "Confirm Seal" }).click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText(
        "seal operation failed",
      );

      await clearError(page, "SealBinding.Seal");
    });
  });

  test.describe("sealed initialized state", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        isFirstRun: false,
        sealStatus: {
          sealed: true,
          initialized: true,
          sharesRequired: 2,
          sharesProvided: 0,
          sharesTotal: 3,
        },
        unsealProgress: {
          sealed: true,
          sharesProvided: 0,
          sharesRequired: 2,
        },
      },
    });

    test("shows unseal section when sealed", async ({ page }) => {
      await page.goto("/");

      // In desktop mode, the sealed state is surfaced via the Seal Manager,
      // not a standalone unseal screen. Navigate directly to Seal Manager.
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Navigate to Seal Manager to see the sealed state.
      await page.locator("aside").getByText("Seal Manager").click();
      await expect(
        page.locator(".breadcrumbs").getByText("Seal Manager"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      const main = page.locator("main");

      // Should show the seal status as Sealed.
      await expect(
        main.locator(".stat-title", { hasText: "Seal Status" }),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(
        main.locator(".badge-warning").getByText("Sealed"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
    });
  });

  test.describe("not configured (uninitialized) state", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        sealStatus: {
          sealed: false,
          initialized: false,
          sharesRequired: 0,
          sharesProvided: 0,
          sharesTotal: 0,
        },
      },
    });

    test("shows 'encryption not configured' panel with Configure affordance", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await page.locator("aside").getByText("Seal Manager").click();

      // No encryption barrier → the "not configured" panel is shown (replacing
      // the old "seal subsystem has not been initialized" alert) and an
      // in-place Configure Encryption affordance is offered.
      await expect(
        page.getByTestId("encryption-not-configured-card"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("seal-status-not-configured")).toBeVisible();
      await expect(page.getByTestId("configure-encryption-btn")).toBeVisible();
    });
  });

  test.describe("seal status error handling", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("displays error toast when seal status fails", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      await injectError(
        page,
        "SealBinding.Status",
        "seal subsystem unavailable",
      );

      await page.locator("aside").getByText("Seal Manager").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(alert.locator("span")).toContainText(
        "seal subsystem unavailable",
      );

      await clearError(page, "SealBinding.Status");
    });
  });
});

// ---------------------------------------------------------------------------
// Settings Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Settings", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("displays connection status", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");

    // Should show Connection section
    const connectionCard = main.locator(".card", { hasText: "Connection" });
    await expect(connectionCard).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Should show status stat title
    await expect(
      connectionCard.locator(".stat-title", { hasText: "Status" }),
    ).toBeVisible();

    // Should show transport stat
    await expect(
      connectionCard.locator(".stat-title", { hasText: "Transport" }),
    ).toBeVisible();

    // Should show address stat
    await expect(
      connectionCard.locator(".stat-title", { hasText: "Address" }),
    ).toBeVisible();
  });

  test("displays theme toggle", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");

    // Should show Theme section
    const themeCard = main.locator(".card", { hasText: "Theme" });
    await expect(themeCard).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Should show theme toggle description
    await expect(
      themeCard.getByText("Toggle between light and dark mode"),
    ).toBeVisible();
  });

  test("displays About section with version info", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");

    // Should show About section
    const aboutCard = main.locator(".card", { hasText: "About" });
    await expect(aboutCard).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Should show version data from SDK (sdk: "0.1.0", server: "embedded")
    await expect(aboutCard.getByText("0.1.0")).toBeVisible();
    await expect(aboutCard.getByText("embedded")).toBeVisible();

    // Should show QRDB description
    await expect(aboutCard.getByText("QuicRaft DB")).toBeVisible();
  });

  test("displays version table with property/value columns", async ({
    page,
  }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");
    const aboutCard = main.locator(".card", { hasText: "About" });

    // Wait for version info to load (SDK returns sdk + server keys)
    await expect(aboutCard.getByText("0.1.0")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });

    // Should show Property and Value columns
    await expect(aboutCard.locator("th", { hasText: "Property" })).toBeVisible();
    await expect(aboutCard.locator("th", { hasText: "Value" })).toBeVisible();

    // Should show version properties from the WailsClient SDK
    await expect(aboutCard.getByText("sdk", { exact: true })).toBeVisible();
    await expect(aboutCard.getByText("server", { exact: true })).toBeVisible();
    await expect(aboutCard.getByText("0.1.0")).toBeVisible();
    await expect(aboutCard.getByText("embedded")).toBeVisible();
  });

  test("theme toggle changes mode label", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");
    const themeCard = main.locator(".card", { hasText: "Theme" });

    await expect(themeCard).toBeVisible({ timeout: LOAD_TIMEOUT });

    // Use the aria-label to find the toggle checkbox and force click it
    // (DaisyUI swap component may have overlapping SVG icons)
    const themeToggle = themeCard.locator(
      "input[aria-label='Toggle dark mode']",
    );
    await themeToggle.click({ force: true });

    // The mode label should still be visible (e.g. "dark mode" or "light mode")
    await expect(themeCard.locator("span.capitalize")).toBeVisible();
  });

  test("shows QRDB divider and description", async ({ page }) => {
    await page.goto("/");
    await expect(
      page.locator(".breadcrumbs").getByText("Home"),
    ).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.locator("aside").getByText("Settings").click();

    const main = page.locator("main");

    // Should show QRDB divider in About card
    const aboutCard = main.locator(".card", { hasText: "About" });
    await expect(aboutCard.locator(".divider")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });

    // Should show the description text
    await expect(
      aboutCard.getByText("High-performance distributed key-value store"),
    ).toBeVisible();
  });
});
