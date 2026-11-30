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
 * Admin groups view: reached from AdminNav "Groups", driven over the
 * GroupBinding mock in fixtures/wails-mock.ts, which speaks the Go transport
 * group wire keys (tenantID, roleIDs, groupID, userID).
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";
import { webTest, injectWebRestMock, type WebMockState } from "./fixtures/web-mode-mock.ts";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Wire group as the mock GroupBinding returns it. */
interface GroupWire {
  id: string;
  tenantID: string;
  name: string;
  description: string;
  roleIDs: string[];
}

/** Waits for the app shell to load. */
async function waitForShell(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Clicks the Groups entry of the admin sidebar. */
async function openGroupsView(page: Page): Promise<void> {
  await page.locator("aside").getByText("Groups", { exact: true }).click();
  await expect(
    page.locator(".breadcrumbs").getByText("Groups", { exact: true }),
  ).toBeVisible();
}

/** Loads the app and navigates to the Groups view. */
async function navigateToGroups(page: Page): Promise<void> {
  await waitForShell(page);
  await openGroupsView(page);
}

/** Seeds a role via the mock RoleBinding and returns its id. */
async function seedRole(page: Page, name: string): Promise<string> {
  return page.evaluate((n: string) => {
    const w = window as unknown as Record<string, unknown>;
    const go = w.go as {
      main: {
        RoleBinding: {
          Create: (req: { name: string; permissions?: string[] }) => Promise<{ id: string }>;
        };
      };
    };
    return go.main.RoleBinding.Create({ name: n, permissions: ["kv:read"] }).then((r) => r.id);
  }, name);
}

/** Seeds a group via the mock GroupBinding, in wire form, and returns its id. */
async function seedGroup(page: Page, name: string, roleIDs: string[] = []): Promise<string> {
  return page.evaluate(
    ({ n, r }: { n: string; r: string[] }) => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          GroupBinding: {
            Create: (req: { name: string; tenantID?: string; roleIDs?: string[] }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.GroupBinding.Create({ name: n, tenantID: "default", roleIDs: r }).then((g) => g.id);
    },
    { n: name, r: roleIDs },
  );
}

/** Reads a group back from the mock GroupBinding by name. */
async function getGroupByName(page: Page, name: string): Promise<GroupWire | null> {
  return page.evaluate((n: string) => {
    const w = window as unknown as Record<string, unknown>;
    const go = w.go as {
      main: {
        GroupBinding: {
          GetByName: (req: { name: string; tenantID?: string }) => Promise<GroupWire>;
        };
      };
    };
    return go.main.GroupBinding.GetByName({ name: n, tenantID: "default" }).catch(() => null);
  }, name);
}

/** Opens the sheet of a listed group. */
async function openGroup(page: Page, name: string): Promise<void> {
  await page.getByTestId("groups-table-row").filter({ hasText: name }).first().click();
  await expect(page.getByTestId("group-name")).toHaveValue(name, { timeout: LOAD_TIMEOUT });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Group Management", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("Groups is reachable from the admin navigation and starts empty", async ({ page }) => {
    await navigateToGroups(page);
    await expect(page.getByTestId("groups-empty")).toContainText("No groups yet");
  });

  test("lists seeded groups", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "engineering");
    await seedGroup(page, "auditors");
    await openGroupsView(page);

    await expect(page.getByTestId("groups-table-row")).toHaveCount(2, { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("groups-table-row").filter({ hasText: "engineering" })).toBeVisible();
    await expect(page.getByTestId("groups-empty")).toHaveCount(0);
  });

  test("creates a group with a role", async ({ page }) => {
    await waitForShell(page);
    const roleID = await seedRole(page, "reader");
    await openGroupsView(page);

    await page.getByTestId("groups-create").click();
    await expect(page).toHaveURL(/#\/access\/groups\?sheet=new$/);
    await page.getByTestId("group-name").fill("analysts");
    await page.getByTestId("group-description").fill("read-only analysts");
    await page.getByTestId("group-role-reader").click();
    await page.getByTestId("group-save").click();

    await expect(page.getByRole("alert").filter({ hasText: "Created group analysts" })).toBeVisible();
    await expect(page.getByTestId("groups-table-row").filter({ hasText: "analysts" })).toBeVisible();
    const group = await getGroupByName(page, "analysts");
    expect(group).not.toBeNull();
    expect(group!.roleIDs).toEqual([roleID]);
    expect(group!.description).toBe("read-only analysts");
  });

  test("an empty name says what to enter", async ({ page }) => {
    await navigateToGroups(page);
    await page.getByTestId("groups-create").click();
    await page.getByTestId("group-save").click();
    await expect(page.getByTestId("group-sheet").getByText("Enter a group name.")).toBeVisible();
  });

  test.describe("with a second tenant", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [
          ...secondLaunchEmbeddedState.tenants,
          { ...secondLaunchEmbeddedState.tenants[0], id: "acme", name: "Acme Tenant" },
        ],
      },
    });

    test("switching the tenant reloads roles and clears the selection", async ({ page }) => {
      await waitForShell(page);
      const seed = (name: string, tenantId: string): Promise<string> =>
        page.evaluate(
          ([n, t]: [string, string]) => {
            const w = window as unknown as Record<string, unknown>;
            const go = w.go as {
              main: {
                RoleBinding: {
                  Create: (req: { name: string; tenantId: string; permissions?: string[] }) => Promise<{ id: string }>;
                };
              };
            };
            return go.main.RoleBinding.Create({ name: n, tenantId: t, permissions: ["kv:read"] }).then((r) => r.id);
          },
          [name, tenantId] as [string, string],
        );
      await seed("reader", "default");
      const auditorID = await seed("auditor", "acme");
      await openGroupsView(page);

      await page.getByTestId("groups-create").click();
      await page.getByTestId("group-name").fill("compliance");
      await page.getByTestId("group-role-reader").click();
      await expect(page.getByTestId("group-role-reader")).toBeChecked();

      await page.getByTestId("group-tenant").selectOption("acme");

      await expect(page.getByTestId("group-role-reader")).toHaveCount(0);
      await expect(page.getByTestId("group-role-auditor")).not.toBeChecked();
      await page.getByTestId("group-role-auditor").click();
      await page.getByTestId("group-save").click();

      const stored = (): Promise<GroupWire | null> =>
        page.evaluate((n: string) => {
          const w = window as unknown as Record<string, unknown>;
          const go = w.go as {
            main: {
              GroupBinding: {
                GetByName: (req: { name: string; tenantID?: string }) => Promise<GroupWire>;
              };
            };
          };
          return go.main.GroupBinding.GetByName({ name: n, tenantID: "acme" }).catch(() => null);
        }, "compliance");
      await expect.poll(async () => (await stored())?.roleIDs ?? null).toEqual([auditorID]);
      expect((await stored())!.tenantID).toBe("acme");
    });
  });

  test("edits the roles of a group", async ({ page }) => {
    await waitForShell(page);
    const readerID = await seedRole(page, "reader");
    const writerID = await seedRole(page, "writer");
    await seedGroup(page, "ops", [readerID]);
    await openGroupsView(page);
    await openGroup(page, "ops");
    await expect(page).toHaveURL(/\?sheet=[^&]+$/);

    // Drop reader, add writer.
    await page.getByTestId("group-role-reader").click();
    await page.getByTestId("group-role-writer").click();
    await page.getByTestId("group-save").click();

    await expect(page.getByRole("alert").filter({ hasText: "Saved group ops" })).toBeVisible();
    await expect.poll(async () => (await getGroupByName(page, "ops"))?.roleIDs ?? null).toEqual([writerID]);
  });

  test("adds then removes a member", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "oncall");
    await openGroupsView(page);
    await openGroup(page, "oncall");

    const members = page.getByTestId("group-members");
    await expect(page.getByTestId("group-members-empty")).toBeVisible();
    await page.getByTestId("group-member-id").fill("42");
    await page.getByTestId("group-member-add").click();
    await expect(page.getByTestId("group-member-row")).toHaveCount(1);
    await expect(members).toContainText("42");

    await page.getByTestId("group-member-remove").click();
    await expect(page.getByTestId("group-member-row")).toHaveCount(0);
    await expect(page.getByTestId("group-members-empty")).toBeVisible();
  });

  test("deletes a group after confirmation", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "retired");
    await openGroupsView(page);
    await openGroup(page, "retired");

    await page.getByTestId("group-delete").click();
    await page.getByTestId("group-delete-confirm").getByRole("button", { name: "Delete group" }).click();

    await expect(page.getByTestId("groups-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(await getGroupByName(page, "retired")).toBeNull();
  });

  test("shows the error when deleting a group fails", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "guarded");
    await openGroupsView(page);
    await openGroup(page, "guarded");

    await injectError(page, "GroupBinding.Delete", "removing the Security Officer role is refused");
    await page.getByTestId("group-delete").click();
    await page.getByTestId("group-delete-confirm").getByRole("button", { name: "Delete group" }).click();
    await expect(
      page.getByRole("alert").filter({ hasText: "removing the Security Officer role is refused" }),
    ).toBeVisible();
    await expect(page.getByTestId("group-sheet")).toBeVisible();
    await clearError(page, "GroupBinding.Delete");
  });
});

// The connect-time admin probes (connection-manager adminViewProbes) offer
// Groups on its own read route: a role delegated only the group list keeps
// the admin section and its Groups view, and a refused group list hides it.
webTest.describe("Admin - Groups nav probe", () => {
  const state: WebMockState = {
    sealStatus: { sealed: false, initialized: false, strategy: "none", hardware_backed: false },
    databases: [{ name: "default", backend: "pebble", status: "open" }],
  };
  // The read route of every other admin view a delegated role may hold.
  const otherRoutes = [
    "**/admin/topology",
    "**/v1/tenants/list",
    "**/peers",
    "**/v1/rebalance/report",
    "**/users/list**",
    "**/roles/list**",
    "**/v1/volume-pools/list",
    "**/certs/list**",
    "**/v1/credentials",
    "**/v1/backups/list",
    "**/v1/audit/events**",
    "**/v1/abac/policies",
    "**/v1/users/factors/list**",
  ];

  async function refuse(page: Page, pattern: string): Promise<void> {
    await page.route(pattern, (route) =>
      route.fulfill({ status: 403, contentType: "application/json", body: '{"error":"forbidden"}' }),
    );
  }

  webTest("keeps Groups for a role delegated only the group list", async ({ page }) => {
    await injectWebRestMock(page, state);
    for (const pattern of otherRoutes) await refuse(page, pattern);
    await page.goto("/");
    const aside = page.locator("aside");
    await expect(aside.getByText("Groups", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
    await expect(aside.getByText("Tenants", { exact: true })).toHaveCount(0);
  });

  webTest("hides Groups when the group list is refused", async ({ page }) => {
    await injectWebRestMock(page, state);
    await refuse(page, "**/groups/list**");
    await page.goto("/");
    const aside = page.locator("aside");
    await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Groups", { exact: true })).toHaveCount(0);
  });
});
