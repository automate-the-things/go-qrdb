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
 * Web-mode cluster-topology detection.
 *
 * The built-in "This Server" web profile carries no recorded topology, so the
 * web UI must derive its server mode from the live /admin/topology endpoint
 * (connection-manager.detectWebServerMode): a server whose topology loads is
 * "raft" and exposes the Cluster / Topology admin nav entries, with three
 * nodes or with one (a single-node Raft server mints its first join token
 * from the Cluster view); a server whose topology cannot be read stays
 * standalone and hides them.
 *
 * This is the mocked counterpart to the real-backend multi-node DOM spec
 * (e2e/dom/cluster-topology.spec.ts) and guards the WebSidebar → AdminNav
 * serverMode wiring against regression.
 */

import type { Page } from "@playwright/test";
import {
  webTest as test,
  expect,
  defaultWebMockState,
  threeNodeTopology,
  singleNodeTopology,
} from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

test.describe("Web mode - cluster topology detection", () => {
  test.describe("multi-node server", () => {
    test.use({
      webMockState: { ...defaultWebMockState, topology: threeNodeTopology },
    });

    test("exposes Cluster + Topology nav when topology reports 3 nodes", async ({ page }) => {
      await page.goto("/");
      const aside = page.locator("aside");

      await expect(aside.getByText("Topology", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(aside.getByRole("button", { name: "Cluster", exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });

  test.describe("single-node server", () => {
    test.use({
      webMockState: { ...defaultWebMockState, topology: singleNodeTopology },
    });

    test("exposes Cluster + Topology nav when topology reports 1 node", async ({ page }) => {
      await page.goto("/");
      const aside = page.locator("aside");

      await expect(aside.getByText("Topology", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(aside.getByRole("button", { name: "Cluster", exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });

  test.describe("server without a readable topology", () => {
    test("hides Cluster + Topology nav when topology cannot be read", async ({ page }) => {
      await page.route("**/admin/topology", (route) =>
        route.fulfill({ status: 404, contentType: "application/json", body: '{"error":"not found"}' }),
      );
      await page.goto("/");

      // The app shell must be loaded before asserting absence — wait for a
      // stable always-present admin nav item first.
      const aside = page.locator("aside");
      await expect(aside.getByText("Seal Manager", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      await expect(aside.getByText("Topology", { exact: true })).toHaveCount(0);
      await expect(aside.getByRole("button", { name: "Cluster", exact: true })).toHaveCount(0);
    });
  });

  test.describe("caller refused the topology and the tenant list", () => {
    // The read route of each admin view a delegated role may hold on its own
    // (connection-manager DELEGATED_ADMIN_VIEWS), keyed by view.
    const delegatedRoutes: Record<string, string> = {
      cluster: "**/peers",
      rebalance: "**/v1/rebalance/report",
      users: "**/users/list**",
      roles: "**/roles/list**",
      groups: "**/groups/list**",
      policies: "**/v1/abac/policies**",
      "volume-pools": "**/v1/volume-pools/list",
      certificates: "**/certs/list**",
      credentials: "**/v1/credentials",
      "tenant-keys": "**/v1/dek/status**",
      backups: "**/v1/backups/list",
      "audit-log": "**/v1/audit/events**",
      embeddings: "**/v1/embedding/models**",
    };

    async function refuse(page: Page, pattern: string): Promise<void> {
      await page.route(pattern, (route) =>
        route.fulfill({ status: 403, contentType: "application/json", body: '{"error":"forbidden"}' }),
      );
    }

    test("keeps the admin section for a role delegated the user list", async ({ page }) => {
      await refuse(page, "**/admin/topology");
      await refuse(page, "**/v1/tenants/list");
      for (const [view, pattern] of Object.entries(delegatedRoutes)) {
        if (view !== "users") await refuse(page, pattern);
      }
      await page.goto("/");

      const aside = page.locator("aside");
      await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(aside.getByText("Tenants", { exact: true })).toHaveCount(0);
      await expect(aside.getByText("Users", { exact: true })).toBeVisible();
    });

    test("keeps the database list for a role refused the dashboard but delegated the user list", async ({ page }) => {
      // admin:status refused: Home (Dashboard) goes, Users stays, so the
      // rail still has groups; Data must render on its own.
      // Only the server status route (admin:status), not the barrier's.
      await page.route(
        (url) => url.pathname === "/status",
        (route) => route.fulfill({ status: 403, contentType: "application/json", body: '{"error":"forbidden"}' }),
      );
      await refuse(page, "**/admin/topology");
      await refuse(page, "**/v1/tenants/list");
      for (const [view, pattern] of Object.entries(delegatedRoutes)) {
        if (view !== "users") await refuse(page, pattern);
      }
      await page.goto("/");

      const aside = page.locator("aside");
      await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(aside.getByRole("button", { name: "Home", exact: true })).toHaveCount(0);
      const data = aside.getByRole("group", { name: "Data", exact: true });
      await expect(data).toHaveCount(1);
      await expect(data.getByRole("button", { name: "New Database" })).toBeVisible();
      await expect(data.getByRole("button").first()).toBeVisible();
    });

    test("hides the admin section when every admin view is refused", async ({ page }) => {
      await refuse(page, "**/admin/topology");
      await refuse(page, "**/v1/tenants/list");
      for (const pattern of Object.values(delegatedRoutes)) {
        await refuse(page, pattern);
      }
      await page.goto("/");

      // The app shell must be loaded before asserting absence — wait for a
      // stable user-plane element first.
      const aside = page.locator("aside");
      await expect(aside.getByRole("group", { name: "Data", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

      await expect(aside.getByRole("group", { name: "Access", exact: true })).toHaveCount(0);
      await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
    });
  });
});
