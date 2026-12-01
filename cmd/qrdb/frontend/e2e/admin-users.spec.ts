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
  holdCall,
  releaseCall,
  userListCalls,
} from "./fixtures/wails-mock.ts";
import { webTest } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

/** Timeout for async operations. */
const LOAD_TIMEOUT = 10_000;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/** Navigates to admin mode and clicks the Users sidebar link. */
async function navigateToUsers(page: Page): Promise<void> {
  await page.goto("/");
  await expect(
    page.locator(".breadcrumbs").getByText("Home"),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });

  // Toggle to admin mode

  // Click Users in sidebar
  await page.locator("aside").getByText("Users").click();
  await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible();
}

/**
 * Seeds a user via the mock binding and returns the created user ID.
 * Must be called before page.goto() or after ensuring mock state is accessible.
 */
async function seedUser(
  page: Page,
  username: string,
  tenant: string = "default",
): Promise<string> {
  return page.evaluate(
    ({ u, t }: { u: string; t: string }) => {
      const w = window as unknown as Record<string, unknown>;
      const go = w.go as {
        main: {
          UserBinding: {
            Create: (req: {
              username: string;
              tenant?: string;
            }) => Promise<{ id: string }>;
          };
        };
      };
      return go.main.UserBinding.Create({ username: u, tenant: t }).then(
        (r) => r.id,
      );
    },
    { u: username, t: tenant },
  );
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

test.describe("Admin - User Management", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test.describe("User list", () => {
    test("shows the empty state with its action when no users exist", async ({ page }) => {
      await navigateToUsers(page);
      const empty = page.getByTestId("users-empty");
      await expect(empty.getByText("No users yet")).toBeVisible();
      await empty.getByRole("button", { name: "Create user" }).click();
      await expect(page.getByTestId("user-sheet")).toBeVisible();
      await expect(page).toHaveURL(/#\/access\/users\?sheet=new$/);
    });

    test("lists users and finds them by name", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "alice");
      await seedUser(page, "bob");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      const rows = page.getByTestId("users-table-row");
      await expect(rows).toHaveCount(2, { timeout: LOAD_TIMEOUT });
      await page.getByTestId("users-search").fill("ALI");
      await expect(rows).toHaveCount(1);
      await expect(rows.first()).toContainText("alice");
      await page.getByTestId("users-search").fill("nobody");
      await expect(page.getByTestId("users-table-empty")).toContainText("No user matches");
    });

    test.describe("past the first page", () => {
      const seeded = [
        ...Array.from({ length: 100 }, (_, i) => ({
          id: String(i + 1),
          username: `user-${String(i + 1).padStart(3, "0")}`,
          tenant: "default",
          tenantId: "default",
          lifecycle: "active",
          createdAt: "2026-01-01T00:00:00Z",
          updatedAt: "2026-01-01T00:00:00Z",
        })),
        {
          id: "101",
          username: "zed",
          email: "zed@example.com",
          tenant: "default",
          tenantId: "default",
          lifecycle: "active",
          createdAt: "2026-01-01T00:00:00Z",
          updatedAt: "2026-01-01T00:00:00Z",
        },
      ];
      test.use({ mockState: { ...secondLaunchEmbeddedState, users: seeded } });

      test("the lookup finds a user on the second page of UserBinding.List", async ({ page }) => {
        await navigateToUsers(page);
        await expect(page.getByTestId("users-table")).toBeVisible({ timeout: LOAD_TIMEOUT });
        await page.getByTestId("users-search").fill("zed");
        const rows = page.getByTestId("users-table-row");
        await expect(rows).toHaveCount(1, { timeout: LOAD_TIMEOUT });
        await expect(rows.first()).toContainText("zed@example.com");
        const calls = await userListCalls(page);
        expect(calls.map((c) => c.page)).toEqual(expect.arrayContaining([1, 2]));
        expect(calls.every((c) => c.pageSize === 100)).toBe(true);
      });
    });

    test("offers Create user and Invite user", async ({ page }) => {
      await navigateToUsers(page);
      await expect(page.getByTestId("users-create")).toHaveText(/Create user/);
      await page.getByTestId("users-more").getByRole("button").first().click();
      await page.getByRole("menuitem", { name: "Invite user" }).click();
      await expect(page.getByTestId("invite-sheet")).toBeVisible();
      await expect(page).toHaveURL(/\?sheet=invite$/);
    });
  });

  test.describe("Create user", () => {
    test("creates a user from the sheet and lists it", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByTestId("users-create").click();
      const sheet = page.getByTestId("user-sheet");
      await expect(sheet.getByRole("heading", { name: "Create user" })).toBeVisible();
      await page.getByTestId("user-username").fill("charlie");
      await page.getByTestId("user-email").fill("charlie@example.com");
      await page.getByTestId("user-save").click();

      await expect(page.getByRole("alert").filter({ hasText: "Created user charlie" })).toBeVisible();
      await expect(sheet).toBeHidden();
      await expect(page.getByTestId("users-table-row").filter({ hasText: "charlie" })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });

    test("an empty username says what to enter", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByTestId("users-create").click();
      await page.getByTestId("user-save").click();
      await expect(page.getByText("Enter a username.")).toBeVisible();
      await expect(page.getByTestId("user-sheet")).toBeVisible();
    });

    test("cancel closes the sheet without creating", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByTestId("users-create").click();
      await page.getByTestId("user-username").fill("should-not-exist");
      await page.getByTestId("user-cancel").click();
      await expect(page.getByTestId("user-sheet")).toBeHidden();
      await expect(page).toHaveURL(/#\/access\/users$/);
      await expect(page.getByText("should-not-exist")).toHaveCount(0);
    });
  });

  test.describe("Create user without a default tenant", () => {
    // A fresh daemon lists only the System tenant; there is no "default".
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [{ id: "system", name: "System", created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-01T00:00:00Z" }],
      },
    });

    test("tenant defaults to the first tenant the server lists", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByTestId("users-create").click();
      const tenant = page.getByTestId("user-tenant");
      await expect(tenant).toHaveValue("system", { timeout: LOAD_TIMEOUT });
      await page.getByTestId("user-username").fill("dana");
      await page.getByTestId("user-save").click();
      await expect(page.getByTestId("users-table-row").filter({ hasText: "dana" })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });

  test.describe("Edit user", () => {
    test("selecting a row opens its sheet at a deep link", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "edit-me");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();
      await page.getByTestId("users-table-row").filter({ hasText: "edit-me" }).click();
      const sheet = page.getByTestId("user-sheet");
      await expect(sheet.getByRole("heading", { name: "edit-me" })).toBeVisible();
      await expect(page.getByTestId("user-username")).toHaveValue("edit-me");
      await expect(page).toHaveURL(new RegExp(`\\?sheet=${id}$`));

      // The deep link reopens the sheet after a reload (the mock's store
      // does not survive it, so only the sheet is checked).
      await page.reload();
      await expect(page.getByTestId("user-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    });

    test("Escape closes the sheet and back reopens it", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "esc-user");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();
      await page.getByTestId("users-table-row").filter({ hasText: "esc-user" }).click();
      await expect(page.getByTestId("user-sheet")).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("user-sheet")).toBeHidden();
      await page.goBack();
      await expect(page.getByTestId("user-sheet")).toBeVisible();
    });
  });

  test.describe("User operations", () => {
    /** Reads the mock's stored user record through the Wails binding. */
    async function mockUser(
      page: Page,
      id: string,
    ): Promise<{ lifecycle: string; roleIds: string[] }> {
      return page.evaluate((uid: string) => {
        const w = window as unknown as {
          go: {
            main: {
              UserBinding: {
                Get: (id: string) => Promise<{ lifecycle: string; roleIds: string[] }>;
              };
            };
          };
        };
        return w.go.main.UserBinding.Get(uid);
      }, id);
    }

    /** Creates a role through the mock binding and returns its id. */
    async function seedRole(page: Page, name: string): Promise<string> {
      return page.evaluate((n: string) => {
        const w = window as unknown as {
          go: {
            main: {
              RoleBinding: {
                Create: (req: { name: string }) => Promise<{ id: string }>;
              };
            };
          };
        };
        return w.go.main.RoleBinding.Create({ name: n }).then((r) => r.id);
      }, name);
    }

    /** Binds a thumbprint to a user through the mock binding. */
    async function seedBinding(page: Page, id: string, thumbprint: string): Promise<void> {
      await page.evaluate(
        ({ uid, tp }: { uid: string; tp: string }) => {
          const w = window as unknown as {
            go: {
              main: {
                UserBinding: {
                  AddCertBinding: (id: string, tp: string, n: number) => Promise<unknown>;
                };
              };
            };
          };
          return w.go.main.UserBinding.AddCertBinding(uid, tp, 0);
        },
        { uid: id, tp: thumbprint },
      );
    }

    /** Re-fetches the user list and opens the named user's detail view. */
    async function openUser(page: Page, name: string): Promise<void> {
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();
      await expect(page.getByText(name, { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await page.getByText(name, { exact: true }).click();
      await expect(page.getByTestId("user-lifecycle-badge")).toBeVisible();
    }

    test("disables an active user", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "dis-user");
      await openUser(page, "dis-user");

      const badge = page.getByTestId("user-lifecycle-badge");
      await expect(badge).toHaveText("active");
      await page.getByTestId("user-disable").click();
      await expect(page.getByTestId("user-enable")).toBeVisible();
      await expect(badge).toHaveText("disabled");
      expect((await mockUser(page, id)).lifecycle).toBe("disabled");
    });

    test("enables a disabled user", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "en-user");
      await page.evaluate((uid: string) => {
        const w = window as unknown as {
          go: { main: { UserBinding: { Disable: (id: string) => Promise<void> } } };
        };
        return w.go.main.UserBinding.Disable(uid);
      }, id);
      await openUser(page, "en-user");

      await expect(page.getByTestId("user-lifecycle-badge")).toHaveText("disabled");
      await page.getByTestId("user-enable").click();
      await expect(page.getByTestId("user-disable")).toBeVisible();
      await expect(page.getByTestId("user-lifecycle-badge")).toHaveText("active");
      expect((await mockUser(page, id)).lifecycle).toBe("active");
    });

    test("an active user offers Suspend and Disable, not Enable", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "act-user");
      await openUser(page, "act-user");

      await expect(page.getByTestId("user-disable")).toHaveText("Disable user");
      await expect(page.getByTestId("user-suspend")).toHaveText("Suspend user");
      await expect(page.getByTestId("user-enable")).toHaveCount(0);
      await expect(page.getByTestId("user-unsuspend")).toHaveCount(0);
    });

    test("suspends an active user over Suspend, not Disable", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "sus-user");
      await page.evaluate(() => {
        const w = window as unknown as {
          go: { main: { UserBinding: Record<string, (...a: unknown[]) => Promise<unknown>> } };
          __disableCalls?: number;
        };
        const b = w.go.main.UserBinding;
        const disable = b["Disable"]!;
        w.__disableCalls = 0;
        b["Disable"] = (...a: unknown[]) => {
          w.__disableCalls = (w.__disableCalls ?? 0) + 1;
          return disable(...a);
        };
      });
      await openUser(page, "sus-user");

      const badge = page.getByTestId("user-lifecycle-badge");
      await page.getByTestId("user-suspend").click();
      await expect(badge).toHaveText("suspended");
      await expect(page.getByTestId("user-unsuspend")).toBeVisible();
      await expect(page.getByTestId("user-suspend")).toHaveCount(0);
      expect((await mockUser(page, id)).lifecycle).toBe("suspended");
      expect(await page.evaluate(() => (window as unknown as { __disableCalls?: number }).__disableCalls)).toBe(0);
    });

    test("enables a pending user: the invitee activates", async ({ page }) => {
      await navigateToUsers(page);
      const id = await page.evaluate((u: string) => {
        const w = window as unknown as {
          go: {
            main: {
              UserBinding: {
                Create: (req: { username: string; lifecycle: string }) => Promise<{ id: string }>;
              };
            };
          };
        };
        return w.go.main.UserBinding.Create({ username: u, lifecycle: "pending" }).then((r) => r.id);
      }, "pend-user");
      await openUser(page, "pend-user");

      const badge = page.getByTestId("user-lifecycle-badge");
      await expect(badge).toHaveText("pending");
      // Pending moves to active or to disabled: both actions are offered.
      await expect(page.getByTestId("user-disable")).toBeVisible();
      await page.getByTestId("user-enable").click();
      await expect(badge).toHaveText("active");
      await expect(page.getByTestId("user-enable")).toHaveCount(0);
      expect((await mockUser(page, id)).lifecycle).toBe("active");
    });

    test("unsuspends a suspended user: the account is reinstated", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "susp-user");
      await page.evaluate((uid: string) => {
        const w = window as unknown as {
          go: { main: { UserBinding: { Suspend: (id: string) => Promise<void> } } };
        };
        return w.go.main.UserBinding.Suspend(uid);
      }, id);
      await openUser(page, "susp-user");

      const badge = page.getByTestId("user-lifecycle-badge");
      await expect(badge).toHaveText("suspended");
      await expect(page.getByTestId("user-disable")).toBeVisible();
      await expect(page.getByTestId("user-enable")).toHaveCount(0);
      await page.getByTestId("user-unsuspend").click();
      await expect(badge).toHaveText("active");
      await expect(page.getByTestId("user-unsuspend")).toHaveCount(0);
      expect((await mockUser(page, id)).lifecycle).toBe("active");
    });

    test("deletes a user after confirmation", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "del-user");
      await openUser(page, "del-user");

      await page.getByTestId("user-delete").click();
      await page.getByTestId("user-delete-confirm").getByRole("button", { name: "Delete user" }).click();
      await expect(page.getByRole("alert").filter({ hasText: "Deleted user del-user" })).toBeVisible();
      await expect(page.getByTestId("users-empty")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });

    test("adds a certificate binding", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "bind-user");
      await openUser(page, "bind-user");

      await expect(page.getByTestId("user-cert-bindings-empty")).toBeVisible();
      await page.getByTestId("user-binding-thumbprint").fill("tp-add-1");
      await page.getByTestId("user-binding-expiry").fill("2031-01-02T03:04");
      await page.getByTestId("user-binding-add").click();
      await expect(page.getByTestId("user-binding-thumbprint-value")).toHaveText("tp-add-1");
      await expect(page.getByTestId("user-binding-row")).toContainText("spki_sha256");
      await expect(page.getByTestId("user-binding-row")).toContainText("2031-01-0");
      await expect(page.getByTestId("user-cert-bindings-empty")).toHaveCount(0);
      await expect(page.getByRole("alert").filter({ hasText: "Certificate bound" })).toBeVisible();
    });

    test("refuses a past certificate binding expiry", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "past-bind-user");
      await openUser(page, "past-bind-user");

      // Count the calls that reach the mock: a refused expiry sends none.
      await page.evaluate(() => {
        const w = window as unknown as {
          go: {
            main: {
              UserBinding: { AddCertBinding: (id: string, tp: string, n?: number) => Promise<unknown> };
            };
          };
          addCertBindingCalls: number;
        };
        const binding = w.go.main.UserBinding;
        const add = binding.AddCertBinding.bind(binding);
        w.addCertBindingCalls = 0;
        binding.AddCertBinding = (id: string, tp: string, n?: number) => {
          w.addCertBindingCalls += 1;
          return add(id, tp, n);
        };
      });

      await page.getByTestId("user-binding-thumbprint").fill("tp-past-1");
      await page.getByTestId("user-binding-expiry").fill("1960-01-01T00:00");
      await page.getByTestId("user-binding-add").click();
      await expect(page.getByTestId("user-cert-bindings").getByText("Expiry must be in the future")).toBeVisible();
      expect(
        await page.evaluate(() => (window as unknown as { addCertBindingCalls: number }).addCertBindingCalls),
      ).toBe(0);
      await expect(page.getByTestId("user-binding-row")).toHaveCount(0);
      await expect(page.getByTestId("user-cert-bindings-empty")).toBeVisible();
    });

    test("removes a certificate binding", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "unbind-user");
      await openUser(page, "unbind-user");

      await page.getByTestId("user-binding-thumbprint").fill("tp-rm-1");
      await page.getByTestId("user-binding-add").click();
      await expect(page.getByTestId("user-binding-row")).toHaveCount(1);
      await page.getByRole("button", { name: "Unbind certificate tp-rm-1" }).click();
      await expect(page.getByTestId("user-binding-row")).toHaveCount(0);
      await expect(page.getByTestId("user-cert-bindings-empty")).toBeVisible();

      // The mock no longer resolves the thumbprint: the lookup says so inline.
      await page.getByTestId("user-cancel").click();
      await page.getByTestId("user-thumbprint-input").fill("tp-rm-1");
      await page.getByTestId("user-thumbprint-submit").click();
      await expect(page.getByTestId("user-thumbprint-not-found")).toHaveText(
        "No user holds this certificate binding.",
      );
    });

    test("a string 'not found' rejection shows the inline not-found result", async ({ page }) => {
      await navigateToUsers(page);
      // The Wails runtime rejects the Go error as a bare string.
      await injectError(page, "UserBinding.GetByCertThumbprint", "user not found");
      await page.getByTestId("user-thumbprint-input").fill("tp-missing");
      await page.getByTestId("user-thumbprint-submit").click();
      await expect(page.getByTestId("user-thumbprint-not-found")).toHaveText(
        "No user holds this certificate binding.",
      );
      await expect(page.getByRole("alert")).toHaveCount(0);
    });

    test("lists the bindings the server holds when a user opens", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "listed-user");
      await seedBinding(page, id, "tp-listed-1");
      await seedBinding(page, id, "tp-listed-2");
      await openUser(page, "listed-user");

      await expect(page.getByTestId("user-binding-thumbprint-value")).toHaveText([
        "tp-listed-1",
        "tp-listed-2",
      ]);
      await expect(page.getByTestId("user-binding-row").first()).toContainText("No expiry");
    });

    test("clears the not-found message on the next lookup", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "nf-user");
      await seedBinding(page, id, "tp-nf-1");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      await page.getByTestId("user-thumbprint-input").fill("tp-unknown");
      await page.getByTestId("user-thumbprint-submit").click();
      await expect(page.getByTestId("user-thumbprint-not-found")).toBeVisible();

      await page.getByTestId("user-thumbprint-input").fill("tp-nf-1");
      await page.getByTestId("user-thumbprint-submit").click();
      await expect(page.getByTestId("user-username")).toHaveValue("nf-user", { timeout: LOAD_TIMEOUT });
      await expect(page.getByTestId("user-thumbprint-not-found")).toHaveCount(0);
    });

    test("finds a user by certificate thumbprint", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "found-user");
      await seedBinding(page, id, "tp-find-1");
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      await page.getByTestId("user-thumbprint-input").fill("tp-find-1");
      await page.getByTestId("user-thumbprint-submit").click();
      await expect(page.getByTestId("user-username")).toHaveValue("found-user", { timeout: LOAD_TIMEOUT });
    });

    test("assigns a role to an existing user at once", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "assign-user");
      const roleId = await seedRole(page, "assign-role");
      await openUser(page, "assign-user");

      await page.getByTestId("user-role-assign-role").check();
      await expect(page.getByText("Role assigned")).toBeVisible();
      expect((await mockUser(page, id)).roleIds).toContain(roleId);
    });

    test("a role whose assign is in flight ignores a second toggle", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "pending-user");
      const roleId = await seedRole(page, "pending-role");
      await openUser(page, "pending-user");

      const box = page.getByTestId("user-role-pending-role");
      await holdCall(page, "RoleBinding.Assign");
      await box.check();
      await expect(box).toBeDisabled();
      // The browser refuses a click on the disabled box: no second call.
      await box.click({ force: true });
      expect(await releaseCall(page, "RoleBinding.Assign")).toBe(1);

      await expect(page.getByText("Role assigned")).toBeVisible();
      await expect(box).toBeEnabled();
      await expect(box).toBeChecked();
      expect((await mockUser(page, id)).roleIds).toEqual([roleId]);
    });

    test("a role change in flight holds the toggles of every other role", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "serial-user");
      const roleA = await seedRole(page, "serial-role-a");
      const roleB = await seedRole(page, "serial-role-b");
      await page.evaluate(
        async ({ uid, rids }: { uid: string; rids: string[] }) => {
          const w = window as unknown as {
            go: {
              main: { RoleBinding: { Assign: (u: string, r: string) => Promise<void> } };
            };
          };
          for (const rid of rids) await w.go.main.RoleBinding.Assign(uid, rid);
        },
        { uid: id, rids: [roleA, roleB] },
      );
      await openUser(page, "serial-user");

      const boxA = page.getByTestId("user-role-serial-role-a");
      const boxB = page.getByTestId("user-role-serial-role-b");
      await expect(boxA).toBeChecked();
      await expect(boxB).toBeChecked();
      await holdCall(page, "RoleBinding.Unassign");
      await boxA.uncheck();
      await expect(boxB).toBeDisabled();
      // The browser refuses a click on the disabled box: B sends no call.
      await boxB.click({ force: true });
      expect(await releaseCall(page, "RoleBinding.Unassign")).toBe(1);

      await expect(page.getByText("Role unassigned")).toBeVisible();
      await expect(boxA).toBeEnabled();
      await expect(boxB).toBeEnabled();
      await expect(boxA).not.toBeChecked();
      await expect(boxB).toBeChecked();
      expect((await mockUser(page, id)).roleIds).toEqual([roleB]);

      await boxB.uncheck();
      await expect(boxB).toBeEnabled();
      await expect(boxB).not.toBeChecked();
      await expect.poll(async () => (await mockUser(page, id)).roleIds).toEqual([]);
    });

    test("a refused assign leaves the role unchecked", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "refused-user");
      await seedRole(page, "refused-role");
      await openUser(page, "refused-user");

      await injectError(page, "RoleBinding.Assign", "permission denied: roles:assign");
      const box = page.getByTestId("user-role-refused-role");
      await box.click();
      await expect(page.getByRole("alert").filter({ hasText: "permission denied: roles:assign" })).toBeVisible();
      await expect(box).not.toBeChecked();
      await expect(box).toBeEnabled();
      expect((await mockUser(page, id)).roleIds).toEqual([]);

      // The stored selection is unchanged too: a retry assigns the role.
      await clearError(page, "RoleBinding.Assign");
      await box.check();
      await expect(page.getByText("Role assigned")).toBeVisible();
      expect((await mockUser(page, id)).roleIds).toHaveLength(1);
    });

    test("unassigns a role from an existing user at once", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "unassign-user");
      const roleId = await seedRole(page, "unassign-role");
      await page.evaluate(
        ({ uid, rid }: { uid: string; rid: string }) => {
          const w = window as unknown as {
            go: {
              main: { RoleBinding: { Assign: (u: string, r: string) => Promise<void> } };
            };
          };
          return w.go.main.RoleBinding.Assign(uid, rid);
        },
        { uid: id, rid: roleId },
      );
      await openUser(page, "unassign-user");

      const box = page.getByTestId("user-role-unassign-role");
      await expect(box).toBeChecked();
      await box.uncheck();
      await expect(page.getByText("Role unassigned")).toBeVisible();
      expect((await mockUser(page, id)).roleIds).not.toContain(roleId);
    });

    test("Save while an unassign is in flight keeps the role revoked", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "race-user");
      const roleId = await seedRole(page, "race-role");
      await page.evaluate(
        ({ uid, rid }: { uid: string; rid: string }) => {
          type Binding = { Assign: (u: string, r: string) => Promise<void>; Unassign: (u: string, r: string) => Promise<void> };
          const w = window as unknown as {
            go: { main: { RoleBinding: Binding } };
            releaseUnassign?: () => void;
          };
          const roles = w.go.main.RoleBinding;
          // The server applies the unassign at once; its response arrives
          // only when the test releases it.
          const unassign = roles.Unassign.bind(roles);
          roles.Unassign = async (u: string, r: string) => {
            await unassign(u, r);
            await new Promise<void>((resolve) => {
              w.releaseUnassign = resolve;
            });
          };
          return roles.Assign(uid, rid);
        },
        { uid: id, rid: roleId },
      );
      await openUser(page, "race-user");

      const box = page.getByTestId("user-role-race-role");
      await expect(box).toBeChecked();
      await box.uncheck();
      await page.waitForFunction(() => typeof (window as { releaseUnassign?: unknown }).releaseUnassign === "function");
      await page.getByTestId("user-save").click();
      await expect(page.getByRole("alert").filter({ hasText: "Saved user race-user" })).toBeVisible();
      await page.evaluate(() => (window as unknown as { releaseUnassign: () => void }).releaseUnassign());

      expect((await mockUser(page, id)).roleIds).not.toContain(roleId);
    });

    test("shows an error toast when adding a binding fails", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "bind-err-user");
      await openUser(page, "bind-err-user");

      await injectError(page, "UserBinding.AddCertBinding", "thumbprint already bound");
      await page.getByTestId("user-binding-thumbprint").fill("tp-err-1");
      await page.getByTestId("user-binding-add").click();
      await expect(page.getByRole("alert").filter({ hasText: "thumbprint already bound" })).toBeVisible();
      await expect(page.getByTestId("user-binding-row")).toHaveCount(0);
      await clearError(page, "UserBinding.AddCertBinding");
    });
  });

  test.describe("Error handling", () => {
    test("displays error toast when user list fails to load", async ({
      page,
    }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Inject error for user listing
      await injectError(page, "UserBinding.List", "permission denied");

      // Navigate to admin > Users
      await page.locator("aside").getByText("Users").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText("permission denied");
    });

    test("displays error toast when user creation fails", async ({
      page,
    }) => {
      await navigateToUsers(page);

      // Inject error for user creation
      await injectError(page, "UserBinding.Create", "username already exists");

      // Open create form
      await page.getByTestId("users-create").click();
      await page.getByTestId("user-username").fill("duplicate");
      await page.getByTestId("user-save").click();

      await expect(page.getByRole("alert").filter({ hasText: "username already exists" })).toBeVisible({
        timeout: 5_000,
      });
      // The sheet stays open with the typed values.
      await expect(page.getByTestId("user-username")).toHaveValue("duplicate");

      // Clear the error for subsequent tests
      await clearError(page, "UserBinding.Create");
    });

    test("recovers from list error after clearing", async ({ page }) => {
      await page.goto("/");
      await expect(
        page.locator(".breadcrumbs").getByText("Home"),
      ).toBeVisible({ timeout: LOAD_TIMEOUT });

      // Inject error
      await injectError(page, "UserBinding.List", "temporary failure");

      await page.locator("aside").getByText("Users").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });

      // Clear the error
      await clearError(page, "UserBinding.List");

      // Navigate away and back to trigger re-fetch
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      // Should now show the empty state without error
      await expect(page.getByTestId("users-empty")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });
});

// ---------------------------------------------------------------------------
// Web-mode regression: user routes must respond with non-404 regardless of
// whether --auth-enabled is set on the server (Bug 2 regression).
// ---------------------------------------------------------------------------

/**
 * Web-mode tests that intercept REST calls and verify the frontend correctly
 * handles 2xx responses from /users routes — specifically confirming that no
 * 404 "route not registered" toast surfaces when --auth-enabled=false.
 */
webTest.describe("Admin - User Management (web mode)", () => {
  const LOAD_TIMEOUT = 10_000;
  const user = (id: string, username: string, tenantID: string) => ({
    id,
    username,
    tenantID,
    roleIDs: [],
    lifecycle: "active",
    system: false,
    createdAt: "2026-01-01T00:00:00Z",
    updatedAt: "2026-01-01T00:00:00Z",
  });

  webTest("the user list reads GET /users/list and lists what it returns", async ({ page }) => {
    const asked: string[] = [];
    await page.route("**/users/list**", (route) => {
      asked.push(new URL(route.request().url()).search);
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ users: [user("web-user-001", "listed-user", "default")], total: 1, hasMore: false }),
      });
    });
    await page.goto("/#/access/users");
    await expect(page.getByTestId("users-table").getByText("listed-user")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(asked.length).toBeGreaterThan(0);
  });

  webTest("the lookup finds a user on the second page of /users/list", async ({ page }) => {
    const pages: { page: string | null; pageSize: string | null }[] = [];
    await page.route("**/users/list**", (route) => {
      const q = new URL(route.request().url()).searchParams;
      pages.push({ page: q.get("page"), pageSize: q.get("pageSize") });
      const n = Number(q.get("page") ?? "1");
      const size = Number(q.get("pageSize") ?? "100");
      const users =
        n === 1
          ? Array.from({ length: size }, (_, i) => user(String(i + 1), `user-${String(i + 1).padStart(3, "0")}`, "default"))
          : [{ ...user("101", "zed", "default"), email: "zed@example.com" }];
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ users, total: size + 1, hasMore: n === 1 }),
      });
    });
    await page.goto("/#/access/users");
    await expect(page.getByTestId("users-table")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("users-search").fill("zed");
    const rows = page.getByTestId("users-table-row");
    await expect(rows).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await expect(rows.first()).toContainText("zed@example.com");
    expect(pages.map((p) => p.page)).toEqual(expect.arrayContaining(["1", "2"]));
    expect(pages.every((p) => p.pageSize === "100")).toBe(true);
  });

  webTest("picking a tenant filter lists that tenant's users", async ({ page }) => {
    await page.route("**/v1/tenants/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ tenants: [{ id: "acme", name: "Acme" }, { id: "globex", name: "Globex" }] }),
      });
    });
    const asked: (string | null)[] = [];
    await page.route("**/users/list**", (route) => {
      const tenant = new URL(route.request().url()).searchParams.get("tenantID");
      asked.push(tenant);
      const users =
        tenant === "acme"
          ? [user("1", "acme-user", "acme")]
          : tenant === "globex"
            ? [user("2", "globex-user", "globex")]
            : [user("1", "acme-user", "acme"), user("2", "globex-user", "globex")];
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ users, total: users.length, hasMore: false }),
      });
    });
    await page.goto("/#/access/users");
    const table = page.getByTestId("users-table");
    const filter = page.getByTestId("users-tenant");
    await expect(filter.locator("option", { hasText: "Globex" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await expect(table.getByText("globex-user")).toBeVisible({ timeout: LOAD_TIMEOUT });

    // The first pick loads the picked tenant, not the previous filter.
    await filter.selectOption("acme");
    await expect(table.getByText("globex-user")).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    await expect(table.getByText("acme-user")).toBeVisible();
    expect(asked.at(-1)).toBe("acme");

    await filter.selectOption("globex");
    await expect(table.getByText("acme-user")).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    await expect(table.getByText("globex-user")).toBeVisible();
    expect(asked.at(-1)).toBe("globex");
  });
});
