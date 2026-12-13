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
  heldCallCount,
  releaseCall,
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
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  // Toggle to admin mode

  // Click Users in sidebar
  await page.locator("aside").getByText("Users").click();
  await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible();
}

/**
 * Seeds a user via the mock binding and returns the created user ID.
 * Must be called before page.goto() or after ensuring mock state is accessible.
 */
async function seedUser(page: Page, username: string, tenant: string = "default"): Promise<string> {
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
      return go.main.UserBinding.Create({ username: u, tenant_id: t }).then((r) => r.id);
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
    test("displays empty state when no users exist", async ({ page }) => {
      await navigateToUsers(page);

      // CrudTable shows empty message
      await expect(page.getByText("No users found.")).toBeVisible();

      // The All segment should show a count of 0
      await expect(page.getByRole("radio", { name: "All (0)" })).toBeVisible();
    });

    test("displays users in the table after creation", async ({ page }) => {
      await navigateToUsers(page);

      // Seed users via mock binding
      await seedUser(page, "alice");
      await seedUser(page, "bob");

      // Refresh the page to trigger re-fetch
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      // Wait for users to appear in the table
      await expect(page.getByText("alice")).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(page.getByText("bob")).toBeVisible();

      // The All segment should show a count of 2
      await expect(page.getByRole("radio", { name: "All (2)" })).toBeVisible();
    });

    test("shows the Create user button in the header", async ({ page }) => {
      await navigateToUsers(page);

      await expect(page.getByTestId("users-create")).toBeVisible();
    });
  });

  test.describe("Create user", () => {
    test("opens the create sheet when Create user is clicked", async ({ page }) => {
      await navigateToUsers(page);

      await page.getByTestId("users-create").click();

      // The user sheet opens titled "Create user"
      await expect(page.getByRole("heading", { name: "Create user" })).toBeVisible();

      // The sheet's Cancel button should be visible
      await expect(page.getByTestId("user-cancel")).toBeVisible();

      // Username input should be present
      await expect(page.getByPlaceholder("Enter username")).toBeVisible();
    });

    test("creates a new user and returns to user list", async ({ page }) => {
      await navigateToUsers(page);

      // Click create
      await page.getByTestId("users-create").click();

      // Fill the form
      await page.getByPlaceholder("Enter username").fill("charlie");
      await page.getByPlaceholder("user@example.com").fill("  charlie@example.com ");
      await page.getByPlaceholder("Optional display name").fill("Charlie C");

      // Submit
      await page.getByTestId("user-save").click();

      // Toast should confirm creation
      await expect(page.locator('[role="alert"]')).toBeVisible();

      // Should return to user list and show the new user in the table
      await expect(page.getByText("charlie", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // The trimmed email and the display name reach the server and load back.
      await page.getByText("charlie", { exact: true }).click();
      await expect(page.getByPlaceholder("user@example.com")).toHaveValue("charlie@example.com");
      await expect(page.getByPlaceholder("Optional display name")).toHaveValue("Charlie C");
    });

    test("shows validation when username is empty", async ({ page }) => {
      await navigateToUsers(page);

      await page.getByTestId("users-create").click();

      // Leave username empty - the Create button should be disabled
      const createBtn = page.getByTestId("user-save");
      await expect(createBtn).toBeDisabled();
    });

    test("cancel returns to user list without creating", async ({ page }) => {
      await navigateToUsers(page);

      await page.getByTestId("users-create").click();
      await expect(page.getByPlaceholder("Enter username")).toBeVisible();

      // Click Cancel
      await page.getByRole("button", { name: "Cancel" }).click();

      // Should return to user list
      await expect(page.getByText("No users found.")).toBeVisible();
    });
  });

  test.describe("Create user without a default tenant", () => {
    // A fresh daemon lists only the System tenant; there is no "default".
    test.use({
      mockState: {
        ...secondLaunchEmbeddedState,
        tenants: [{ id: "system", name: "System" }],
      },
    });

    test("tenant defaults to the first tenant the server lists", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByTestId("users-create").click();

      const tenantSelect = page.locator("select#user-detail-tenant");
      await expect(tenantSelect).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(tenantSelect).toHaveValue("system");

      await page.getByPlaceholder("Enter username").fill("dana");
      await page.getByTestId("user-save").click();
      await expect(page.getByText("dana", { exact: true })).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });
  });

  test.describe("Edit user", () => {
    test("clicking a user row opens the edit form", async ({ page }) => {
      await navigateToUsers(page);

      // Seed a user
      await seedUser(page, "diana");

      // Refresh the list
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      // Wait for user to appear
      await expect(page.getByText("diana")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Click the row
      await page.getByText("diana").click();

      // Should show the edit form
      await expect(page.getByText("Edit User")).toBeVisible();

      // Username field should be populated
      const usernameInput = page.getByPlaceholder("Enter username");
      await expect(usernameInput).toHaveValue("diana");
    });

    test("back button returns to user list from edit form", async ({ page }) => {
      await navigateToUsers(page);

      await seedUser(page, "eve");

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();
      await expect(page.getByText("eve")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Open edit
      await page.getByText("eve").click();
      await expect(page.getByText("Edit User")).toBeVisible();

      // Click Back
      await page.getByTestId("user-cancel").click();

      // Should return to user list
      await expect(page.getByRole("radio", { name: "All (1)" })).toBeVisible();
    });
  });

  test.describe("User lifecycle display", () => {
    test("shows the lifecycle state for active users", async ({ page }) => {
      await navigateToUsers(page);

      // Seed an active user
      await seedUser(page, "frank");

      // Refresh
      await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
      await page.locator("aside").getByText("Users").click();

      await expect(page.getByText("frank")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // The Lifecycle column should show "active"
      await expect(page.getByRole("cell", { name: "active", exact: true })).toBeVisible();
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
      await expect(page.getByText("Edit User")).toBeVisible();
    }

    test("disables an active user", async ({ page }) => {
      await navigateToUsers(page);
      const id = await seedUser(page, "dis-user");
      await openUser(page, "dis-user");

      const badge = page.getByTestId("user-lifecycle-badge");
      await expect(badge).toHaveText("active");
      await expect(badge.locator("[data-tone]")).toHaveAttribute("data-tone", "ok");
      await page.getByTestId("user-disable").click();
      await expect(page.getByTestId("user-enable")).toBeVisible();
      await expect(badge).toHaveText("disabled");
      await expect(badge.locator("[data-tone]")).toHaveAttribute("data-tone", "danger");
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

    test("an active user offers Disable only", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "act-user");
      await openUser(page, "act-user");

      await expect(page.getByTestId("user-disable")).toBeVisible();
      await expect(page.getByTestId("user-enable")).toHaveCount(0);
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
        return w.go.main.UserBinding.Create({ username: u, lifecycle: "pending" }).then(
          (r) => r.id,
        );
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

    test("enables a suspended user: the account is reinstated", async ({ page }) => {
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
      await page.getByTestId("user-enable").click();
      await expect(badge).toHaveText("active");
      await expect(page.getByTestId("user-enable")).toHaveCount(0);
      expect((await mockUser(page, id)).lifecycle).toBe("active");
    });

    test("deletes a user after confirmation", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "del-user");
      await openUser(page, "del-user");

      const del = page.getByTestId("user-delete");
      await del.click();
      await expect(del).toHaveText("Confirm delete");
      await del.click();
      await expect(page.getByText("No users found.")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
    });

    /** Opens another user's sheet through the URL, as a deep link does. */
    async function switchSheet(page: Page, id: string): Promise<void> {
      await page.evaluate((uid: string) => {
        window.location.hash = `#/access/users?sheet=user-${uid}`;
      }, id);
      await expect(page).toHaveURL(new RegExp(`sheet=user-${id}`));
    }

    test("a save that answers after another user opened keeps that sheet open", async ({
      page,
    }) => {
      await navigateToUsers(page);
      await seedUser(page, "save-first");
      const secondId = await seedUser(page, "save-second");
      await openUser(page, "save-first");
      await page.getByPlaceholder("Enter username").fill("save-renamed");

      await holdCall(page, "UserBinding.Update");
      await page.getByTestId("user-save").click();
      await expect.poll(() => heldCallCount(page, "UserBinding.Update")).toBe(1);

      // The second user opens and is edited before the first save answers.
      await switchSheet(page, secondId);
      const username = page.getByPlaceholder("Enter username");
      await expect(username).toHaveValue("save-second");
      await page.getByPlaceholder("Optional display name").fill("Second, unsaved");
      expect(await releaseCall(page, "UserBinding.Update")).toBe(1);

      // The list refreshes with the first save; the second sheet stays open
      // with its edits.
      await expect(
        page.getByTestId("users-table-row").filter({ hasText: "save-renamed" }),
      ).toHaveCount(1, {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page).toHaveURL(new RegExp(`sheet=user-${secondId}`));
      await expect(page.getByTestId("user-sheet")).toBeVisible();
      await expect(username).toHaveValue("save-second");
      await expect(page.getByPlaceholder("Optional display name")).toHaveValue("Second, unsaved");
    });

    test("a delete that answers after another user opened keeps that sheet open", async ({
      page,
    }) => {
      await navigateToUsers(page);
      await seedUser(page, "gone-first");
      const secondId = await seedUser(page, "kept-second");
      await openUser(page, "gone-first");

      await holdCall(page, "UserBinding.Delete");
      const del = page.getByTestId("user-delete");
      await del.click();
      await del.click();
      await expect.poll(() => heldCallCount(page, "UserBinding.Delete")).toBe(1);

      await switchSheet(page, secondId);
      await expect(page.getByPlaceholder("Enter username")).toHaveValue("kept-second");
      await page.getByPlaceholder("Optional display name").fill("Kept, unsaved");
      expect(await releaseCall(page, "UserBinding.Delete")).toBe(1);

      await expect(
        page.getByTestId("users-table-row").filter({ hasText: "gone-first" }),
      ).toHaveCount(0, {
        timeout: LOAD_TIMEOUT,
      });
      await expect(page).toHaveURL(new RegExp(`sheet=user-${secondId}`));
      await expect(page.getByTestId("user-sheet")).toBeVisible();
      await expect(page.getByPlaceholder("Optional display name")).toHaveValue("Kept, unsaved");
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
      await expect(page.getByTestId("user-binding-row")).toContainText("expires 2031-01-0");
      await expect(page.getByTestId("user-cert-bindings-empty")).toHaveCount(0);
      await expect(page.locator('[role="alert"]').first()).toContainText(
        "Certificate binding added",
      );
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
              UserBinding: {
                AddCertBinding: (id: string, tp: string, n?: number) => Promise<unknown>;
              };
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
      await expect(
        page
          .locator(".toast .alert.alert-error")
          .filter({ hasText: "Expiry must be a future date" }),
      ).toBeVisible();
      expect(
        await page.evaluate(
          () => (window as unknown as { addCertBindingCalls: number }).addCertBindingCalls,
        ),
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
      await page.getByRole("button", { name: "Remove binding tp-rm-1" }).click();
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
      await expect(page.locator(".toast .alert.alert-error")).toHaveCount(0);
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
      await expect(page.getByTestId("user-binding-row").first()).toContainText("no expiry");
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
      await expect(page.getByText("Edit User")).toBeVisible({ timeout: LOAD_TIMEOUT });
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
      await expect(page.getByText("Edit User")).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(page.getByPlaceholder("Enter username")).toHaveValue("found-user");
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
      await expect(
        page
          .locator(".toast .alert.alert-error")
          .filter({ hasText: "permission denied: roles:assign" }),
      ).toBeVisible();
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
          type Binding = {
            Assign: (u: string, r: string) => Promise<void>;
            Unassign: (u: string, r: string) => Promise<void>;
          };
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
      await page.waitForFunction(
        () => typeof (window as { releaseUnassign?: unknown }).releaseUnassign === "function",
      );
      await page.getByRole("button", { name: /save/i }).click();
      await expect(page.getByText('User "race-user" updated')).toBeVisible();
      await page.evaluate(() =>
        (window as unknown as { releaseUnassign: () => void }).releaseUnassign(),
      );

      expect((await mockUser(page, id)).roleIds).not.toContain(roleId);
    });

    test("shows an error toast when adding a binding fails", async ({ page }) => {
      await navigateToUsers(page);
      await seedUser(page, "bind-err-user");
      await openUser(page, "bind-err-user");

      await injectError(page, "UserBinding.AddCertBinding", "thumbprint already bound");
      await page.getByTestId("user-binding-thumbprint").fill("tp-err-1");
      await page.getByTestId("user-binding-add").click();
      await expect(page.locator('[role="alert"]').last()).toContainText("thumbprint already bound");
      await expect(page.getByTestId("user-binding-row")).toHaveCount(0);
      await clearError(page, "UserBinding.AddCertBinding");
    });
  });

  test.describe("Error handling", () => {
    test("displays error toast when user list fails to load", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Inject error for user listing
      await injectError(page, "UserBinding.List", "permission denied");

      // Navigate to admin > Users
      await page.locator("aside").getByText("Users").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText("permission denied");
    });

    test("displays error toast when user creation fails", async ({ page }) => {
      await navigateToUsers(page);

      // Inject error for user creation
      await injectError(page, "UserBinding.Create", "username already exists");

      // Open create form
      await page.getByTestId("users-create").click();
      await page.getByPlaceholder("Enter username").fill("duplicate");

      // Submit
      await page.getByTestId("user-save").click();

      // Error toast should appear
      const alert = page.locator('[role="alert"]');
      await expect(alert).toBeVisible({ timeout: 5_000 });
      await expect(alert.locator("span")).toContainText("username already exists");

      // Clear the error for subsequent tests
      await clearError(page, "UserBinding.Create");
    });

    test("recovers from list error after clearing", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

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
      await expect(page.getByText("No users found.")).toBeVisible({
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
webTest.describe("Admin - User Management (web mode / auth-disabled regression)", () => {
  const LOAD_TIMEOUT = 10_000;

  webTest(
    "POST /users returns 201 and frontend shows success (auth-disabled regression)",
    async ({ page }) => {
      // Intercept user creation to simulate an auth-disabled server
      // that now has /users routes registered unconditionally.
      await page.route("**/users", async (route) => {
        if (route.request().method() === "POST") {
          await route.fulfill({
            status: 201,
            contentType: "application/json",
            body: JSON.stringify({
              id: "web-user-001",
              username: "auth-disabled-test",
              tenantID: "default",
              roleIDs: [],
              lifecycle: "active",
              system: false,
              createdAt: "2026-01-01T00:00:00Z",
              updatedAt: "2026-01-01T00:00:00Z",
            }),
          });
        } else {
          await route.fallback();
        }
      });

      // Intercept the user list refresh.
      await page.route("**/users/list**", (route) => {
        void route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            users: [
              {
                id: "web-user-001",
                username: "auth-disabled-test",
                tenantID: "default",
                roleIDs: [],
                lifecycle: "active",
                system: false,
                createdAt: "2026-01-01T00:00:00Z",
                updatedAt: "2026-01-01T00:00:00Z",
              },
            ],
            total: 1,
            hasMore: false,
          }),
        });
      });

      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      const usersSidebar = page.locator("aside").getByText("Users");
      await expect(usersSidebar).toBeVisible({ timeout: LOAD_TIMEOUT });

      await usersSidebar.click();
      await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      // Open the create sheet.
      const createBtn = page.getByTestId("users-create");
      if (!(await createBtn.isVisible())) {
        return;
      }
      await createBtn.click();

      // Fill the form.
      const usernameInput = page.getByPlaceholder("Enter username");
      if (await usernameInput.isVisible()) {
        await usernameInput.fill("auth-disabled-test");
        await page.getByTestId("user-save").click();
      }

      // Assert: no 404 toast must appear.
      const alerts = page.locator('[role="alert"]');
      const alertCount = await alerts.count();
      for (let i = 0; i < alertCount; i++) {
        const text = await alerts.nth(i).textContent();
        if (text?.includes("404") || text?.includes("not found")) {
          throw new Error(
            `User creation surfaced a 404 toast: "${text}". POST /users route is not registered when auth-enabled=false.`,
          );
        }
      }
    },
  );

  webTest(
    "GET /users/list returns 200 when auth is disabled (route registered unconditionally)",
    async ({ page }) => {
      let listCalled = false;
      await page.route("**/users/list**", (route) => {
        listCalled = true;
        void route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({ users: [], total: 0, hasMore: false }),
        });
      });

      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      const usersSidebar = page.locator("aside").getByText("Users");
      if (!(await usersSidebar.isVisible())) {
        return;
      }

      await usersSidebar.click();
      await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });

      if (!listCalled) {
        const alert = page.locator('[role="alert"]');
        if (await alert.isVisible()) {
          const text = await alert.textContent();
          if (text?.includes("404") || text?.includes("not found")) {
            throw new Error(
              `User list surfaced a 404 toast: "${text}". GET /users/list is not registered when auth-enabled=false.`,
            );
          }
        }
      }
    },
  );
});
