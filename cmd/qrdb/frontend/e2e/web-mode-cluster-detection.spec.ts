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
      "volume-pools": "**/v1/volume-pools/list",
      certificates: "**/certs/list**",
      credentials: "**/v1/credentials",
      backups: "**/v1/backups/list",
      "audit-log": "**/v1/audit/events**",
      policies: "**/v1/abac/policies",
      "auth-factors": "**/v1/users/factors/list**",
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

    test("offers a policy-only operator Policies and not the other access pages", async ({ page }) => {
      await refuse(page, "**/admin/topology");
      await refuse(page, "**/v1/tenants/list");
      for (const [view, pattern] of Object.entries(delegatedRoutes)) {
        if (view !== "policies") await refuse(page, pattern);
      }
      // The caller's own permission check stays open to every operator.
      await page.route("**/permissions/authorize", (route) =>
        route.fulfill({ status: 200, contentType: "application/json", body: '{"allowed":false}' }),
      );
      await page.goto("/");

      const aside = page.locator("aside");
      await expect(aside.getByRole("group", { name: "Access", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(aside.getByText("Policies", { exact: true })).toBeVisible();
      for (const label of ["Tenants", "Users", "Roles", "Groups", "Certificates", "Auth factors"]) {
        await expect(aside.getByText(label, { exact: true })).toHaveCount(0);
      }
    });

    test("hides Policies, Permissions and Auth factors when their routes are refused", async ({ page }) => {
      await refuse(page, "**/v1/abac/policies");
      await refuse(page, "**/v1/users/factors/list**");
      await refuse(page, "**/permissions/authorize");
      await page.goto("/");

      const aside = page.locator("aside");
      await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
      for (const label of ["Policies", "Permissions", "Auth factors"]) {
        await expect(aside.getByText(label, { exact: true })).toHaveCount(0);
      }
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
