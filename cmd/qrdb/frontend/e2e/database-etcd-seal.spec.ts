/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * The database page's etcd listener and per-database seal (#1792).
 *
 * The etcd section runs on the desktop mock (DatabaseBinding.UpdateEtcd).
 * Seal and unseal run on the desktop mock too (DatabaseBinding.Seal and
 * Unseal); the web tier drives POST /v1/databases/{name}/seal and
 * /unseal through route mocks.
 */
import { expect as baseExpect } from "@playwright/test";
import type { Page, Route } from "@playwright/test";
import {
  test,
  expect,
  gotoAndWaitForApp,
  injectError,
  clearError,
  secondLaunchEmbeddedState,
  raftClusterState,
  type MockState,
} from "./fixtures/wails-mock.ts";
import { webTest } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

const etcdState: MockState = {
  ...secondLaunchEmbeddedState,
  databases: [
    { name: "etcddb", backend: "pebble", status: "open", protocol: { mysql: false, postgresql: false } },
    { name: "vault", backend: "pebble", status: "open", data_dir: "/data/vault", barrier: { enabled: true, mode: "passphrase" } },
  ],
  // vault's barrier is initialized: a barrier never initialized reports no
  // strategy (StorageBarrier.Status), and its page offers no seal or unseal.
  databaseBarrierInitializedAt: { vault: "2026-11-01T00:00:00Z" },
};

// The etcd controls show only on a raft server for a raft-backend database
// (row #1886), so the etcd cases run there.
const etcdRaftState: MockState = {
  ...raftClusterState,
  databases: [{ name: "etcddb", backend: "raft", status: "open", protocol: { mysql: false, postgresql: false } }],
};

async function openDatabase(page: Page, name: string): Promise<void> {
  await gotoAndWaitForApp(page);
  await page.goto(`/#/databases?sheet=database-${name}`);
  await expect(page.getByTestId("database-detail")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Database page - etcd listener", () => {
  test.use({ mockState: etcdRaftState });

  test("turning the listener on saves the listen address and advertised URLs", async ({ page }) => {
    await openDatabase(page, "etcddb");
    const section = page.getByTestId("db-settings-etcd");
    await expect(section.getByRole("heading", { name: "etcd listener" })).toBeVisible();
    await expect(section.getByLabel("Listen address")).toHaveCount(0);

    await section.getByRole("switch", { name: "etcd v3 protocol" }).click();
    await section.getByLabel("Listen address").fill("0.0.0.0:2379");
    await section.getByLabel("Advertised client URLs").fill("https://db.example.com:2379");
    await section.getByRole("button", { name: "Save etcd listener" }).click();

    await expect(page.locator('[role="alert"]').filter({ hasText: "etcd listener saved." })).toBeVisible({ timeout: 5_000 });
    const saved = await page.evaluate(async () => {
      const w = window as unknown as {
        go: { main: { DatabaseBinding: { Get: (n: string) => Promise<{ protocol?: { etcd?: unknown } }> } } };
      };
      return (await w.go.main.DatabaseBinding.Get("etcddb")).protocol?.etcd;
    });
    expect(saved).toEqual({ enabled: true, listenAddr: "0.0.0.0:2379", advertiseClientUrls: ["https://db.example.com:2379"] });
  });

  test("a listen address that is not host:port blocks the save", async ({ page }) => {
    await openDatabase(page, "etcddb");
    const section = page.getByTestId("db-settings-etcd");
    await section.getByRole("switch", { name: "etcd v3 protocol" }).click();
    await section.getByLabel("Listen address").fill("not an address");
    await expect(section.getByText("Listen address must be host:port.")).toBeVisible();
    await expect(section.getByRole("button", { name: "Save etcd listener" })).toBeDisabled();
  });

  test("a refused update shows the server's error", async ({ page }) => {
    await openDatabase(page, "etcddb");
    await injectError(page, "DatabaseBinding.UpdateEtcd", "address already in use");
    const section = page.getByTestId("db-settings-etcd");
    await section.getByRole("switch", { name: "etcd v3 protocol" }).click();
    await section.getByLabel("Listen address").fill("127.0.0.1:2379");
    await section.getByRole("button", { name: "Save etcd listener" }).click();
    await expect(section.getByText("address already in use")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "DatabaseBinding.UpdateEtcd");
  });
});

test.describe("Database page - seal on desktop", () => {
  test.use({ mockState: etcdState });

  test("seals the database, then unseals it with its passphrase", async ({ page }) => {
    await openDatabase(page, "vault");
    const seal = page.getByTestId("database-seal");
    await expect(seal.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });

    await seal.getByTestId("database-seal-button").click();
    await page.getByTestId("database-seal-confirm-confirm").click();
    await expect(seal.getByTestId("database-seal-state")).toContainText("Sealed", { timeout: LOAD_TIMEOUT });
    await expect(seal.getByTestId("database-seal-state")).not.toContainText("Unsealed");

    await seal.getByTestId("database-unseal-passphrase").fill("vault-passphrase");
    await seal.getByTestId("database-unseal-button").click();
    await expect(seal.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
    await expect(seal.getByTestId("database-seal-button")).toBeVisible();
  });

  test("a database without a barrier has no seal section", async ({ page }) => {
    await openDatabase(page, "etcddb");
    await expect(page.getByTestId("database-info")).toBeVisible();
    await expect(page.getByTestId("database-seal")).toHaveCount(0);
  });
});

webTest.describe("Database page - seal and unseal (web)", () => {
  webTest("seals after a confirm, then unseals with the passphrase", async ({ page }) => {
    let sealed = false;
    let unsealBody: unknown = null;
    const json = (route: Route, body: unknown): void => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
    };
    const info = { name: "vault", backend: "pebble", status: "open", barrier: { enabled: true, mode: "passphrase" } };
    await page.route("**/v1/databases/list", (route) => json(route, { databases: [info] }));
    await page.route("**/v1/databases/vault", (route) => json(route, info));
    await page.route("**/v1/databases/vault/barrier/status", (route) =>
      json(route, { sealed, strategy: "passphrase", hardware_backed: false, initialized_at: "2026-11-01T00:00:00Z" }),
    );
    await page.route("**/v1/databases/vault/seal", (route) => {
      sealed = true;
      void route.fulfill({ status: 204 });
    });
    await page.route("**/v1/databases/vault/unseal", (route) => {
      unsealBody = route.request().postDataJSON();
      sealed = false;
      void route.fulfill({ status: 204 });
    });

    await page.goto("/");
    await baseExpect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.goto("/#/databases?sheet=database-vault");

    const seal = page.getByTestId("database-seal");
    await baseExpect(seal.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
    await seal.getByTestId("database-seal-button").click();
    await page.getByTestId("database-seal-confirm-confirm").click();
    await baseExpect(seal.getByTestId("database-seal-state")).toContainText("Sealed", { timeout: 5_000 });

    await seal.getByTestId("database-unseal-passphrase").fill("correct horse");
    await seal.getByTestId("database-unseal-button").click();
    await baseExpect(seal.getByTestId("database-seal-state")).toContainText("Unsealed", { timeout: 5_000 });
    baseExpect(unsealBody).toEqual({ secret: "correct horse" });
  });
});
