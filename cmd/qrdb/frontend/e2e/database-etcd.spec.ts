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
 * The database wizard enables etcd (row #1886), on the desktop mock
 * (DatabaseBinding.Create, AdminBinding.Capabilities).
 *
 * The etcd control is offered only where the server can serve it: a raft
 * server, a database on the raft backend, and a binary with etcd compiled
 * in (capabilities `etcd`). When it is on, the create request carries
 * protocol.etcd with the listen address and the advertised client URLs.
 */

import type { Page } from "@playwright/test";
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
import { captureDatabaseCreates, capturedDatabaseCreates } from "./fixtures/database-create-capture.ts";

const STEP_TIMEOUT = 10_000;

async function openWizard(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: STEP_TIMEOUT });
  await page.locator("aside").getByText("New Database").click();
  await expect(page.getByRole("heading", { name: "Database Name & Engine" })).toBeVisible({ timeout: STEP_TIMEOUT });
}

/**
 * Walks Name → Storage (choosing `backend`) → [Raft] → Protocols. The Raft
 * step is present on a raft server only.
 */
async function advanceToProtocols(
  page: Page,
  backend: string,
  raft: boolean,
  errors: Record<string, string> = {},
): Promise<void> {
  await openWizard(page);
  for (const [method, message] of Object.entries(errors)) await injectError(page, method, message);
  await page.locator("#db-name").fill("etcd-db");
  await page.getByRole("button", { name: "Next" }).click();

  await expect(page.getByRole("heading", { name: "Storage Backend" })).toBeVisible({ timeout: STEP_TIMEOUT });
  await page.locator(`input[name="db-storage-backend"][value="${backend}"]`).check();
  await page.getByRole("button", { name: "Next" }).click();

  if (raft) {
    await expect(page.getByRole("heading", { name: "Raft Configuration" })).toBeVisible({ timeout: STEP_TIMEOUT });
    await page.getByRole("button", { name: "Next" }).click();
  }
  await expect(page.getByRole("heading", { name: "Protocols" })).toBeVisible({ timeout: STEP_TIMEOUT });
}

/** From Protocols through Barrier and Summary to Create Database. */
async function advanceProtocolsToCreate(page: Page): Promise<void> {
  await page.getByRole("button", { name: "Next" }).click();
  await expect(page.getByRole("heading", { name: "Database Encryption Barrier" })).toBeVisible({ timeout: STEP_TIMEOUT });
  await page.getByRole("button", { name: "Next" }).click();
  await expect(page.getByRole("heading", { name: "Review Configuration" })).toBeVisible({ timeout: STEP_TIMEOUT });
  await page.locator("main").getByRole("button", { name: "Create Database" }).click();
}

test.describe("Database wizard - etcd on a raft server", () => {
  test.use({ mockState: raftClusterState });

  test("the raft backend is offered on a raft server", async ({ page }) => {
    await openWizard(page);
    await page.locator("#db-name").fill("etcd-db");
    await page.getByRole("button", { name: "Next" }).click();
    await expect(page.locator('input[name="db-storage-backend"][value="raft"]')).toHaveCount(1, { timeout: STEP_TIMEOUT });
  });

  test("etcd on sends protocol.etcd with the listen address and advertised URLs", async ({ page }) => {
    await captureDatabaseCreates(page);
    await advanceToProtocols(page, "raft", true);

    const main = page.locator("main");
    await main.getByTestId("db-wizard-etcd-enabled").check();
    await expect(main.getByLabel("etcd listen address")).toHaveValue("localhost:2379");
    await main.getByLabel("etcd listen address").fill("127.0.0.1:23790");
    await main.getByLabel("Advertised client URLs").fill("https://n1.example.com:23790");
    await advanceProtocolsToCreate(page);

    const creates = await capturedDatabaseCreates(page);
    expect(creates).toHaveLength(1);
    expect(creates[0].backend).toBe("raft");
    expect(creates[0].protocol).toEqual({
      mysql: false,
      postgresql: false,
      etcd: { enabled: true, listenAddr: "127.0.0.1:23790", advertiseClientUrls: ["https://n1.example.com:23790"] },
    });
  });

  test("etcd on without advertised URLs sends none", async ({ page }) => {
    await captureDatabaseCreates(page);
    await advanceToProtocols(page, "raft", true);

    await page.locator("main").getByTestId("db-wizard-etcd-enabled").check();
    await advanceProtocolsToCreate(page);

    const creates = await capturedDatabaseCreates(page);
    expect(creates[0].protocol).toEqual({
      mysql: false,
      postgresql: false,
      etcd: { enabled: true, listenAddr: "localhost:2379" },
    });
  });

  test("etcd on with a blank listen address keeps Next disabled", async ({ page }) => {
    await advanceToProtocols(page, "raft", true);

    const main = page.locator("main");
    await main.getByTestId("db-wizard-etcd-enabled").check();
    await main.getByLabel("etcd listen address").fill("   ");
    await expect(main.getByText("A listen address is required.")).toBeVisible();
    await expect(page.getByRole("button", { name: "Next" })).toBeDisabled();

    await main.getByLabel("etcd listen address").fill("localhost:2379");
    await expect(page.getByRole("button", { name: "Next" })).toBeEnabled();
  });

  test("etcd left off sends no protocol.etcd", async ({ page }) => {
    await captureDatabaseCreates(page);
    await advanceToProtocols(page, "raft", true);
    await expect(page.locator("main").getByTestId("db-wizard-etcd-enabled")).not.toBeChecked();
    await advanceProtocolsToCreate(page);

    const creates = await capturedDatabaseCreates(page);
    expect(creates[0].protocol).toBeUndefined();
  });

  test("a non-raft backend offers no etcd control", async ({ page }) => {
    await captureDatabaseCreates(page);
    await advanceToProtocols(page, "pebble", true);
    await expect(page.locator("main").getByText("MySQL", { exact: true })).toBeVisible();
    await expect(page.getByTestId("db-wizard-etcd-enabled")).toHaveCount(0);
  });

  test("a refused capabilities call offers no etcd control, shows the error and sends no protocol.etcd", async ({ page }) => {
    await captureDatabaseCreates(page);
    await advanceToProtocols(page, "raft", true, { "AdminBinding.Capabilities": "permission denied" });

    const main = page.locator("main");
    await expect(main.getByTestId("db-wizard-etcd-capabilities-error")).toContainText("permission denied", {
      timeout: STEP_TIMEOUT,
    });
    await expect(main.getByTestId("db-wizard-etcd-enabled")).toHaveCount(0);
    await advanceProtocolsToCreate(page);

    const creates = await capturedDatabaseCreates(page);
    expect(creates).toHaveLength(1);
    expect(creates[0].protocol).toBeUndefined();
    await clearError(page, "AdminBinding.Capabilities");
  });
});

test.describe("Database wizard - etcd not compiled in", () => {
  const noEtcd: MockState = { ...raftClusterState, capabilitiesEtcd: false };
  test.use({ mockState: noEtcd });

  test("capabilities answering etcd false offers no etcd control", async ({ page }) => {
    await advanceToProtocols(page, "raft", true);
    await expect(page.locator("main").getByText("MySQL", { exact: true })).toBeVisible();
    await expect(page.getByTestId("db-wizard-etcd-enabled")).toHaveCount(0);
  });
});

test.describe("Database wizard - etcd on a standalone server", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("a standalone server offers neither the raft backend nor etcd", async ({ page }) => {
    await captureDatabaseCreates(page);
    await openWizard(page);
    await page.locator("#db-name").fill("etcd-db");
    await page.getByRole("button", { name: "Next" }).click();
    await expect(page.getByRole("heading", { name: "Storage Backend" })).toBeVisible({ timeout: STEP_TIMEOUT });
    await expect(page.locator('input[name="db-storage-backend"][value="raft"]')).toHaveCount(0);
    await page.getByRole("button", { name: "Next" }).click();

    await expect(page.getByRole("heading", { name: "Protocols" })).toBeVisible({ timeout: STEP_TIMEOUT });
    await expect(page.getByTestId("db-wizard-etcd-enabled")).toHaveCount(0);
    await advanceProtocolsToCreate(page);

    const creates = await capturedDatabaseCreates(page);
    expect(creates[0].protocol).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------
// Detail page (row #1886 slice 3): the recorded setting, its label, and the
// reasons the edit controls are absent.
// ---------------------------------------------------------------------------

const etcdOn = {
  name: "kv",
  backend: "raft",
  status: "open",
  protocol: {
    mysql: false,
    postgresql: false,
    etcd: { enabled: true, listenAddr: "127.0.0.1:23790", advertiseClientUrls: ["https://n1.example.com:23790"] },
  },
};

function withDatabases(base: MockState, databases: Record<string, unknown>[]): MockState {
  return { ...base, databases } as MockState;
}

/** Opens the app, optionally injects binding errors, then the database's sheet. */
async function openDatabase(page: Page, name: string, errors: Record<string, string> = {}): Promise<void> {
  await gotoAndWaitForApp(page);
  for (const [method, message] of Object.entries(errors)) await injectError(page, method, message);
  await page.goto(`/#/databases?sheet=database-${name}`);
  await expect(page.getByTestId("database-detail")).toBeVisible({ timeout: STEP_TIMEOUT });
}

async function storedEtcd(page: Page, name: string): Promise<unknown> {
  return page.evaluate(async (n: string) => {
    const w = window as unknown as {
      go: { main: { DatabaseBinding: { Get: (x: string) => Promise<{ protocol?: { etcd?: unknown } }> } } };
    };
    return (await w.go.main.DatabaseBinding.Get(n)).protocol?.etcd;
  }, name);
}

test.describe("Database page - etcd on a raft server", () => {
  test.use({ mockState: withDatabases(raftClusterState, [etcdOn]) });

  test("an enabled etcd shows as configured with its note, address and URLs", async ({ page }) => {
    await openDatabase(page, "kv");
    const section = page.getByTestId("db-settings-etcd");
    await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: configured");
    await expect(section.getByTestId("db-etcd-note")).toHaveText(
      "Recorded setting. This page does not report whether the listener is running.",
    );
    await expect(section.getByTestId("db-etcd-listen-addr")).toHaveText("127.0.0.1:23790");
    await expect(section.getByTestId("db-etcd-advertise")).toHaveText("https://n1.example.com:23790");
    await expect(section.getByText(/listening/i)).toHaveCount(0);
    await expect(section.getByTestId("db-etcd-off-reason")).toHaveCount(0);
    await expect(section.getByRole("switch", { name: "etcd v3 protocol" })).toBeVisible();
  });

  test("disabling calls UpdateEtcd with enabled false and shows off", async ({ page }) => {
    await openDatabase(page, "kv");
    const section = page.getByTestId("db-settings-etcd");
    await section.getByRole("switch", { name: "etcd v3 protocol" }).click();
    await section.getByRole("button", { name: "Save etcd listener" }).click();
    await expect(section.getByTestId("outcome-success")).toHaveText("etcd listener turned off.", { timeout: STEP_TIMEOUT });
    await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: off");
    expect(await storedEtcd(page, "kv")).toEqual({ enabled: false, listenAddr: "" });
  });

  test("a refused update shows the server's error and leaves the shown values unchanged", async ({ page }) => {
    await openDatabase(page, "kv", { "DatabaseBinding.UpdateEtcd": "address already in use" });
    const section = page.getByTestId("db-settings-etcd");
    await section.getByLabel("Listen address").fill("127.0.0.1:23791");
    await section.getByRole("button", { name: "Save etcd listener" }).click();
    await expect(section.getByTestId("outcome-error")).toContainText("address already in use", { timeout: STEP_TIMEOUT });
    await expect(section.getByTestId("db-etcd-listen-addr")).toHaveText("127.0.0.1:23790");
    await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: configured");
    await clearError(page, "DatabaseBinding.UpdateEtcd");
  });

  test("a refused capabilities call shows the error and keeps the etcd controls off", async ({ page }) => {
    await openDatabase(page, "kv", { "AdminBinding.Capabilities": "permission denied" });
    const section = page.getByTestId("db-settings-etcd");
    await expect(section.getByTestId("db-etcd-capabilities-error")).toContainText("permission denied", {
      timeout: STEP_TIMEOUT,
    });
    await expect(section.getByTestId("db-etcd-off-reason")).toContainText(
      "the server's capabilities could not be read: ",
    );
    await expect(section.getByRole("switch", { name: "etcd v3 protocol" })).toHaveCount(0);
    await expect(section.getByRole("button", { name: "Save etcd listener" })).toHaveCount(0);
    await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: configured");
    await expect(section.getByTestId("db-etcd-listen-addr")).toHaveText("127.0.0.1:23790");
    await clearError(page, "AdminBinding.Capabilities");
  });
});

test.describe("Database page - etcd absent fields", () => {
  test.use({
    mockState: withDatabases(raftClusterState, [
      { name: "noproto", backend: "raft", status: "open" },
      { name: "noetcd", backend: "raft", status: "open", protocol: { mysql: true, postgresql: false } },
      {
        name: "nourls",
        backend: "raft",
        status: "open",
        protocol: { mysql: false, postgresql: false, etcd: { enabled: true, listenAddr: "127.0.0.1:2379" } },
      },
    ]),
  });

  for (const name of ["noproto", "noetcd"]) {
    test(`${name}: shows etcd off, never undefined`, async ({ page }) => {
      await openDatabase(page, name);
      const section = page.getByTestId("db-settings-etcd");
      await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: off");
      await expect(section.getByText("undefined")).toHaveCount(0);
    });
  }

  test("no advertised URLs shows none", async ({ page }) => {
    await openDatabase(page, "nourls");
    const section = page.getByTestId("db-settings-etcd");
    await expect(section.getByTestId("db-etcd-advertise")).toHaveText("none");
    await expect(section.getByText("undefined")).toHaveCount(0);
  });
});

test.describe("Database page - etcd gated", () => {
  test.describe("standalone node", () => {
    test.use({ mockState: withDatabases(secondLaunchEmbeddedState, [{ ...etcdOn, backend: "pebble" }]) });

    test("names the standalone reason, offers no edit, and still shows the recorded values", async ({ page }) => {
      await openDatabase(page, "kv");
      const section = page.getByTestId("db-settings-etcd");
      await expect(section.getByTestId("db-etcd-off-reason")).toHaveText("Not available: standalone node.");
      await expect(section.getByTestId("db-etcd-listen-addr")).toHaveText("127.0.0.1:23790");
      await expect(section.getByRole("switch")).toHaveCount(0);
      await expect(section.getByRole("button", { name: "Save etcd listener" })).toHaveCount(0);
    });
  });

  test.describe("non-raft backend", () => {
    test.use({
      mockState: withDatabases(raftClusterState, [
        { name: "peb", backend: "pebble", status: "open", protocol: { mysql: false, postgresql: false } },
      ]),
    });

    test("names the backend reason and offers no edit", async ({ page }) => {
      await openDatabase(page, "peb");
      const section = page.getByTestId("db-settings-etcd");
      await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: off");
      await expect(section.getByTestId("db-etcd-off-reason")).toHaveText(
        "Not available: the database's backend is not raft.",
      );
      await expect(section.getByRole("switch")).toHaveCount(0);
    });
  });

  test.describe("etcd not compiled in", () => {
    test.use({ mockState: { ...withDatabases(raftClusterState, [etcdOn]), capabilitiesEtcd: false } });

    test("names the not-compiled reason and offers no edit", async ({ page }) => {
      await openDatabase(page, "kv");
      const section = page.getByTestId("db-settings-etcd");
      await expect(section.getByTestId("db-etcd-off-reason")).toHaveText(
        "Not available: etcd is not compiled into this server.",
      );
      await expect(section.getByRole("switch")).toHaveCount(0);
      await expect(section.getByTestId("db-etcd-state")).toHaveText("etcd: configured");
    });
  });
});
