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
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Clicks the Groups entry of the admin sidebar. */
async function openGroupsView(page: Page): Promise<void> {
  await page.locator("aside").getByText("Groups", { exact: true }).click();
  await expect(page.locator(".breadcrumbs").getByText("Groups", { exact: true })).toBeVisible();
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
async function seedGroup(
  page: Page,
  name: string,
  roleIDs: string[] = [],
  tenant = "default",
): Promise<string> {
  return page.evaluate(
    ({ n, r, t }: { n: string; r: string[]; t: string }) => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          GroupBinding: {
            Create: (req: {
              name: string;
              tenantID?: string;
              roleIDs?: string[];
            }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.GroupBinding.Create({ name: n, tenantID: t, roleIDs: r }).then(
        (g) => g.id,
      );
    },
    { n: name, r: roleIDs, t: tenant },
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

/** Seeds a user of the default tenant via the mock UserBinding and returns its id. */
async function seedUser(page: Page, username: string, tenant = "default"): Promise<string> {
  return page.evaluate(
    ({ u, t }: { u: string; t: string }) => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          UserBinding: {
            Create: (req: { username: string; tenant_id?: string }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.UserBinding.Create({ username: u, tenant_id: t }).then((r) => String(r.id));
    },
    { u: username, t: tenant },
  );
}

/** Opens the detail sheet of a listed group. */
async function openGroup(page: Page, name: string): Promise<void> {
  await page.getByTestId("groups-table").getByRole("cell", { name, exact: true }).click();
  await expect(page.getByTestId("group-detail-sheet")).toBeVisible();
  await expect(page.getByTestId("group-name")).toHaveValue(name);
}

/** The role switch of the open group sheet. */
function roleSwitch(page: Page, name: string) {
  return page.getByRole("switch", { name, exact: true });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - Group Management", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("Groups is reachable from the admin navigation and starts empty", async ({ page }) => {
    await navigateToGroups(page);
    await expect(page.getByTestId("groups-empty")).toBeVisible();
    await expect(page.getByTestId("groups-empty")).toContainText("No groups yet");
  });

  test("lists seeded groups", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "engineering");
    await seedGroup(page, "auditors");
    await openGroupsView(page);

    const table = page.getByTestId("groups-table");
    await expect(table.getByRole("cell", { name: "engineering", exact: true })).toBeVisible();
    await expect(table.getByRole("cell", { name: "auditors", exact: true })).toBeVisible();
    await expect(page.getByTestId("groups-empty")).toHaveCount(0);
  });

  test("creates a group with a role", async ({ page }) => {
    await waitForShell(page);
    const roleID = await seedRole(page, "reader");
    await openGroupsView(page);

    await page.getByRole("button", { name: "Create group" }).first().click();
    await expect(page).toHaveURL(/sheet=create-group/);
    const sheet = page.getByTestId("group-create-sheet");
    await expect(sheet).toBeVisible();
    await page.getByTestId("group-name").fill("analysts");
    await page.getByTestId("group-description").fill("read-only analysts");
    await roleSwitch(page, "reader").click();
    await expect(roleSwitch(page, "reader")).toHaveAttribute("aria-checked", "true");
    await page.getByTestId("group-save").click();

    await expect(sheet).toHaveCount(0);
    await expect(
      page.getByTestId("groups-table").getByRole("cell", { name: "analysts", exact: true }),
    ).toBeVisible();
    const group = await getGroupByName(page, "analysts");
    expect(group).not.toBeNull();
    expect(group!.roleIDs).toEqual([roleID]);
    expect(group!.description).toBe("read-only analysts");
  });

  test("an empty name is refused in the form", async ({ page }) => {
    await navigateToGroups(page);
    await page.getByTestId("groups-create").click();
    await page.getByTestId("group-save").click();
    await expect(page.getByText("Enter a group name, unique within its tenant.")).toBeVisible();
    await expect(page.getByTestId("group-create-sheet")).toBeVisible();
  });

  test.describe("with a second tenant", () => {
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [
          ...secondLaunchEmbeddedState.tenants,
          { ...secondLaunchEmbeddedState.tenants[0], id: "acme", name: "Acme Tenant" },
        ],
        // The admin signed in belongs to default, so a user list with no
        // tenant lists default only.
        callerTenant: "default",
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
                  Create: (req: {
                    name: string;
                    tenantId: string;
                    permissions?: string[];
                  }) => Promise<{ id: string }>;
                };
              };
            };
            return go.main.RoleBinding.Create({
              name: n,
              tenantId: t,
              permissions: ["kv:read"],
            }).then((r) => r.id);
          },
          [name, tenantId] as [string, string],
        );
      await seed("reader", "default");
      const auditorID = await seed("auditor", "acme");
      await openGroupsView(page);

      await page.getByTestId("groups-create").click();
      await expect(page.getByTestId("group-create-sheet")).toBeVisible();
      await page.getByTestId("group-tenant").selectOption("default");
      await page.getByTestId("group-name").fill("compliance");
      await roleSwitch(page, "reader").click();
      await expect(roleSwitch(page, "reader")).toHaveAttribute("aria-checked", "true");

      await page.getByTestId("group-tenant").selectOption("acme");

      await expect(roleSwitch(page, "reader")).toHaveCount(0);
      await expect(roleSwitch(page, "auditor")).toBeVisible();
      await expect(roleSwitch(page, "auditor")).toHaveAttribute("aria-checked", "false");
      await roleSwitch(page, "auditor").click();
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
      // The list follows the new group to its tenant.
      await expect(page.getByTestId("groups-tenant")).toHaveValue("acme");
      await expect(
        page.getByTestId("groups-table").getByRole("cell", { name: "compliance", exact: true }),
      ).toBeVisible();
    });

    test("adds a member to a group of another tenant from that tenant's users", async ({ page }) => {
      await waitForShell(page);
      await seedGroup(page, "acme-ops", [], "acme");
      await seedUser(page, "dave", "default");
      const erinID = await seedUser(page, "erin", "acme");
      await openGroupsView(page);
      await page.getByTestId("groups-tenant").selectOption("acme");
      await openGroup(page, "acme-ops");

      const members = page.getByTestId("group-members");
      await expect(members.getByTestId("group-members-empty")).toBeVisible();
      // The picker offers the group's tenant's users, not the caller's.
      const picker = page.getByTestId("group-member-user");
      await expect(picker.locator("option", { hasText: "erin" })).toHaveCount(1);
      await expect(picker.locator("option", { hasText: "dave" })).toHaveCount(0);
      await picker.selectOption({ label: "erin" });
      await expect(picker).toHaveValue(erinID);
      await page.getByTestId("group-member-add").click();
      await expect(members.getByRole("cell", { name: "erin", exact: true })).toBeVisible();
      await expect(members.getByRole("cell", { name: erinID, exact: true })).toBeVisible();
    });
  });

  test("edits the roles of a group", async ({ page }) => {
    await waitForShell(page);
    const readerID = await seedRole(page, "reader");
    const writerID = await seedRole(page, "writer");
    await seedGroup(page, "ops", [readerID]);
    await openGroupsView(page);
    await openGroup(page, "ops");

    // Drop reader, add writer.
    await expect(roleSwitch(page, "reader")).toHaveAttribute("aria-checked", "true");
    await roleSwitch(page, "reader").click();
    await roleSwitch(page, "writer").click();
    await page.getByTestId("group-description").fill("on call");
    await page.getByTestId("group-save").click();

    await expect(
      page.getByTestId("groups-table").getByRole("cell", { name: "on call", exact: true }),
    ).toBeVisible();
    const group = await getGroupByName(page, "ops");
    expect(group!.roleIDs).toEqual([writerID]);
    expect(group!.description).toBe("on call");
  });

  test("a refused save shows a form-level alert, not a Name field error", async ({ page }) => {
    await waitForShell(page);
    const officerID = await seedRole(page, "officer");
    await seedGroup(page, "guarded-roles");
    await openGroupsView(page);
    await openGroup(page, "guarded-roles");

    await injectError(page, "GroupBinding.Update", "granting the Security Officer role is refused");
    await roleSwitch(page, "officer").click();
    await page.getByTestId("group-save").click();
    const alert = page.getByTestId("group-save-error");
    await expect(alert).toContainText("The group was not saved:");
    await expect(alert).toContainText("granting the Security Officer role is refused");
    // Shown once, in the form alert: the Name field carries no error.
    await expect(page.getByText("The group was not saved:")).toHaveCount(1);
    await expect(page.getByTestId("group-detail-sheet")).toBeVisible();
    expect((await getGroupByName(page, "guarded-roles"))!.roleIDs).not.toContain(officerID);
    await clearError(page, "GroupBinding.Update");

    // The next save clears the alert.
    await page.getByTestId("group-save").click();
    await expect(page.getByTestId("group-save-error")).toHaveCount(0);
  });

  test("adds then removes a member picked from the tenant's users", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "oncall");
    const userID = await seedUser(page, "alice");
    await openGroupsView(page);
    await openGroup(page, "oncall");

    const members = page.getByTestId("group-members");
    await expect(members.getByTestId("group-members-empty")).toBeVisible();
    await page.getByTestId("group-member-user").selectOption({ label: "alice" });
    await expect(page.getByTestId("group-member-user")).toHaveValue(userID);
    await page.getByTestId("group-member-add").click();
    await expect(members.getByRole("cell", { name: "alice", exact: true })).toBeVisible();
    await expect(members.getByRole("cell", { name: userID, exact: true })).toBeVisible();
    // A member is no longer offered.
    await expect(
      page.getByTestId("group-member-user").locator("option", { hasText: "alice" }),
    ).toHaveCount(0);

    await members.getByRole("button", { name: "Remove alice" }).click();
    await expect(members.getByTestId("group-member-remove")).toHaveCount(0);
    await expect(members.getByTestId("group-members-empty")).toBeVisible();
  });

  test("deletes a group through the confirm dialog that names it", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "retired");
    await openGroupsView(page);
    await openGroup(page, "retired");

    await page.getByTestId("group-delete").click();
    const confirm = page.getByTestId("group-delete-confirm");
    await expect(confirm).toContainText('Delete group "retired"');
    await page.getByTestId("group-delete-confirm-confirm").click();

    await expect(page.getByTestId("groups-empty")).toBeVisible();
    await expect(page.getByTestId("group-detail-sheet")).toHaveCount(0);
    expect(await getGroupByName(page, "retired")).toBeNull();
  });

  test("shows the error when deleting a group fails", async ({ page }) => {
    await waitForShell(page);
    await seedGroup(page, "guarded");
    await openGroupsView(page);
    await openGroup(page, "guarded");

    await injectError(page, "GroupBinding.Delete", "removing the Security Officer role is refused");
    await page.getByTestId("group-delete").click();
    await page.getByTestId("group-delete-confirm-confirm").click();
    await expect(page.locator('[role="alert"]').last()).toContainText(
      "removing the Security Officer role is refused",
    );
    await expect(page.getByTestId("group-detail-sheet")).toBeVisible();
    expect(await getGroupByName(page, "guarded")).not.toBeNull();
    await clearError(page, "GroupBinding.Delete");
  });

  test("a deep link opens the group's sheet once the list loads", async ({ page }) => {
    await waitForShell(page);
    const id = await seedGroup(page, "linked");
    await page.evaluate((gid: string) => {
      window.location.hash = `#/access/groups?sheet=group-${gid}`;
    }, id);

    await expect(page.getByTestId("group-detail-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("group-name")).toHaveValue("linked");
  });

  test("a deep link to an unknown group offers nothing to act on", async ({ page }) => {
    await waitForShell(page);
    await page.evaluate(() => {
      window.location.hash = "#/access/groups?sheet=group-999";
    });

    await expect(page.getByTestId("group-detail-missing")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("group-delete")).toHaveCount(0);
    await expect(page.getByTestId("group-save")).toHaveCount(0);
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
    "**/v1/abac/policies**",
    "**/v1/volume-pools/list",
    "**/certs/list**",
    "**/v1/credentials",
    "**/v1/backups/list",
    "**/v1/audit/events**",
  ];

  async function refuse(page: Page, pattern: string): Promise<void> {
    await page.route(pattern, (route) =>
      route.fulfill({
        status: 403,
        contentType: "application/json",
        body: '{"error":"forbidden"}',
      }),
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
