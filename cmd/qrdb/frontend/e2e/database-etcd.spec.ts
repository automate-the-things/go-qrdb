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
async function advanceToProtocols(page: Page, backend: string, raft: boolean): Promise<void> {
  await openWizard(page);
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
