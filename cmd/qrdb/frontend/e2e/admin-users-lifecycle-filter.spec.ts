// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// Access > Users (#1793): the lifecycle filter carried in the URL, the row
// Activate user action on pending accounts, and the user sheet deep link
// (?sheet=user-<id>) that back and forward close and reopen.

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

/** Creates a user through the mock binding, in the given lifecycle, and returns its ID. */
async function seedUser(page: Page, username: string, lifecycle = "active"): Promise<string> {
  return page.evaluate(
    ({ u, l }: { u: string; l: string }) => {
      const w = window as unknown as {
        go: {
          main: {
            UserBinding: {
              Create: (req: { username: string; lifecycle: string }) => Promise<{ id: string }>;
              Get: (id: string) => Promise<{ lifecycle: string }>;
            };
          };
        };
      };
      return w.go.main.UserBinding.Create({ username: u, lifecycle: l }).then((r) => r.id);
    },
    { u: username, l: lifecycle },
  );
}

/** Reads a user's lifecycle from the mock store. */
async function storedLifecycle(page: Page, id: string): Promise<string> {
  return page.evaluate((uid: string) => {
    const w = window as unknown as {
      go: { main: { UserBinding: { Get: (id: string) => Promise<{ lifecycle: string }> } } };
    };
    return w.go.main.UserBinding.Get(uid).then((u) => u.lifecycle);
  }, id);
}

/** Loads the app, seeds an active and a pending user, and opens Users. */
async function openUsersWithPending(page: Page): Promise<{ activeId: string; pendingId: string }> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  const activeId = await seedUser(page, "amber");
  const pendingId = await seedUser(page, "piper", "pending");
  await page.locator("aside").getByText("Users").click();
  await expect(page.getByTestId("users-table-row")).toHaveCount(2, { timeout: LOAD_TIMEOUT });
  return { activeId, pendingId };
}

test.describe("Admin - Users lifecycle filter and sheet", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("the Pending segment shows the pending count and filters the list", async ({ page }) => {
    await openUsersWithPending(page);

    const pending = page.getByRole("radio", { name: "Pending (1)" });
    await expect(pending).toBeVisible();
    await expect(page.getByRole("radio", { name: "All (2)" })).toBeChecked();

    await pending.click();
    await expect(pending).toBeChecked();
    await expect(page).toHaveURL(/filter=pending/);
    await expect(page.getByTestId("users-table-row")).toHaveCount(1);
    await expect(page.getByTestId("users-table-row")).toContainText("piper");

    // Back restores the unfiltered list, forward the Pending filter.
    await page.goBack();
    await expect(page.getByRole("radio", { name: "All (2)" })).toBeChecked();
    await expect(page.getByTestId("users-table-row")).toHaveCount(2);
    await page.goForward();
    await expect(page.getByRole("radio", { name: "Pending (1)" })).toBeChecked();
    await expect(page.getByTestId("users-table-row")).toHaveCount(1);
  });

  test("a pending row activates in place", async ({ page }) => {
    const { pendingId } = await openUsersWithPending(page);

    // Only the pending row offers the action.
    const activate = page.getByTestId("users-row-activate");
    await expect(activate).toHaveCount(1);
    await expect(activate).toHaveAccessibleName("Activate user piper");
    await activate.click();

    await expect(page.getByText('User "piper" activated')).toBeVisible();
    await expect(page.getByTestId("users-row-activate")).toHaveCount(0);
    await expect(page.getByRole("radio", { name: "Pending (0)" })).toBeVisible();
    await expect(page.getByRole("radio", { name: "Active (2)" })).toBeVisible();
    expect(await storedLifecycle(page, pendingId)).toBe("active");
    // The row action does not open the sheet.
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("a refused row activate says why and reloads the list", async ({ page }) => {
    const { pendingId } = await openUsersWithPending(page);
    // The account left pending behind the page's back.
    await page.evaluate((uid: string) => {
      const w = window as unknown as {
        go: { main: { UserBinding: { Disable: (id: string) => Promise<void> } } };
      };
      return w.go.main.UserBinding.Disable(uid);
    }, pendingId);

    await page.getByTestId("users-row-activate").click();
    await expect(page.getByText('Could not activate "piper"')).toBeVisible();
    await expect(page.getByTestId("users-row-activate")).toHaveCount(0);
    await expect(page.getByRole("radio", { name: "Disabled (1)" })).toBeVisible();
  });

  test("the user sheet deep link opens the sheet; back closes it, forward reopens it", async ({
    page,
  }) => {
    const { activeId } = await openUsersWithPending(page);

    await page.goto(`/#/access/users?sheet=user-${activeId}`);
    const sheet = page.getByTestId("user-sheet");
    await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByRole("heading", { name: "Edit user" })).toBeVisible();
    await expect(page.getByPlaceholder("Enter username")).toHaveValue("amber");

    await page.goBack();
    await expect(sheet).toHaveCount(0);
    await expect(page).not.toHaveURL(/sheet=/);
    await expect(page.getByTestId("users-table-row")).toHaveCount(2);

    await page.goForward();
    await expect(sheet).toBeVisible();
    await expect(page.getByPlaceholder("Enter username")).toHaveValue("amber");
  });

  test("a row opens its sheet in the URL; Cancel closes it", async ({ page }) => {
    const { pendingId } = await openUsersWithPending(page);

    await page
      .getByTestId("users-table-row")
      .filter({ hasText: "piper" })
      .getByText("piper", { exact: true })
      .click();
    await expect(page).toHaveURL(new RegExp(`sheet=user-${pendingId}`));
    await expect(page.getByTestId("user-lifecycle-badge")).toHaveText("pending");
    await expect(page.getByTestId("user-activate")).toBeVisible();

    await page.getByTestId("user-cancel").click();
    await expect(page.getByTestId("user-sheet")).toHaveCount(0);
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("Home's pending-users item lands on Users with Pending selected", async ({ page }) => {
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await seedUser(page, "amber");
    await seedUser(page, "piper", "pending");
    // Re-enter Home so it reads the seeded users.
    await page.locator("aside").getByText("Users").click();
    await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();

    await page.getByText("Activate 1 pending user").click();
    await expect(page).toHaveURL(/#\/access\/users\?filter=pending/);
    await expect(page.getByRole("radio", { name: "Pending (1)" })).toBeChecked({
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByTestId("users-table-row")).toHaveCount(1);
  });

  test("the lookups open the found user's sheet", async ({ page }) => {
    const { activeId } = await openUsersWithPending(page);

    await page.getByTestId("user-lookup-input").fill("amber");
    await page.getByTestId("user-lookup-submit").click();
    await expect(page).toHaveURL(new RegExp(`sheet=user-${activeId}`));
    await expect(page.getByPlaceholder("Enter username")).toHaveValue("amber");
    await page.getByTestId("user-cancel").click();

    await page.getByTestId("user-lookup-input").fill("nobody");
    await page.getByTestId("user-lookup-submit").click();
    await expect(page.getByTestId("user-lookup-not-found")).toContainText(
      'No user with username "nobody"',
    );
    await expect(page.getByTestId("user-sheet")).toHaveCount(0);
  });
});
