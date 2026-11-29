// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * users-roles-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Drives the Users and Roles access pages against a live qrdbd (seal "none",
 * auth off, so the harness runs as the system-tenant admin):
 *
 *   1. Roles → create two custom roles.
 *   2. Users → create a user holding the first role.
 *   3. Both appear in their lists and sheets.
 *   4. User sheet → move the user from the first role to the second
 *      (roles.unassign / roles.assign).
 *   5. Delete the user, then both roles.
 *
 * Every step is checked after a full page reload, so the state shown comes
 * from the daemon and not from the page's local state.
 */

import { test, expect, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

const ROLE_A = "e2e-role-a";
const ROLE_B = "e2e-role-b";
const USER = "e2e-user";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Loads the app shell fresh from the daemon and opens an access page. */
async function openPage(page: Page, label: "Users" | "Roles"): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator(`aside button[title="${label}"]`).click();
  await expect(page.getByRole("heading", { level: 1, name: label })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Expects the success toast with the given text. */
async function expectToast(page: Page, text: string): Promise<void> {
  // On a miss, report the alerts on screen, so a daemon refusal is named by
  // its message rather than as a missing success toast.
  try {
    await expect(page.getByRole("alert").filter({ hasText: text }).last()).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const alerts = await page.getByRole("alert").allInnerTexts();
    throw new Error(`expected toast "${text}"; alerts: ${JSON.stringify(alerts)}\n${err}`, { cause: err });
  }
}

/** The list row holding the given text. */
function row(page: Page, testid: "users-table" | "roles-table", text: string) {
  return page.getByTestId(`${testid}-row`).filter({ hasText: text });
}

/** Creates a custom role through the role sheet. */
async function createRole(page: Page, name: string): Promise<void> {
  await openPage(page, "Roles");
  await page.getByTestId("roles-create").click();
  await expect(page.getByTestId("role-sheet")).toBeVisible();
  // A fresh daemon has no "default" tenant: the form starts on System.
  await expect(page.getByTestId("role-tenant")).toHaveValue("system", { timeout: LOAD_TIMEOUT });
  await page.getByTestId("role-name").fill(name);
  await page.getByTestId("role-save").click();
  await expectToast(page, `Created role ${name}`);
}

/** Opens the user's sheet after a reload. */
async function openUser(page: Page): Promise<void> {
  await openPage(page, "Users");
  await row(page, "users-table", USER).first().click({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("user-username")).toHaveValue(USER, { timeout: LOAD_TIMEOUT });
}

test("roles + users create, assign, reassign, delete round-trip (UI ↔ live daemon)", async ({ page }) => {
  // Some twenty page loads against a live daemon: past the 30 s default.
  test.setTimeout(120_000);
  expect(daemon).not.toBeNull();

  // --- 1. Two custom roles ---------------------------------------------------
  await createRole(page, ROLE_A);
  await createRole(page, ROLE_B);

  await openPage(page, "Roles");
  await expect(row(page, "roles-table", ROLE_A)).toHaveCount(1, { timeout: LOAD_TIMEOUT });
  await expect(row(page, "roles-table", ROLE_B)).toHaveCount(1);

  // The role sheet shows the persisted role.
  await row(page, "roles-table", ROLE_A).click();
  await expect(page.getByTestId("role-name")).toHaveValue(ROLE_A, { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("role-delete")).toBeVisible();

  // --- 2. A user holding role A ----------------------------------------------
  await openPage(page, "Users");
  await page.getByTestId("users-create").click();
  await expect(page.getByTestId("user-tenant")).toHaveValue("system", { timeout: LOAD_TIMEOUT });
  await page.getByTestId("user-username").fill(USER);
  await page.getByTestId("user-email").fill(`${USER}@example.test`);
  await page.getByTestId(`user-role-${ROLE_A}`).click();
  await expect(page.getByTestId(`user-role-${ROLE_A}`)).toBeChecked();
  await page.getByTestId("user-save").click();
  await expectToast(page, `Created user ${USER}`);

  // --- 3. Listed, and the sheet shows role A only ----------------------------
  await openUser(page);
  await expect(page.getByTestId(`user-role-${ROLE_A}`)).toBeChecked();
  await expect(page.getByTestId(`user-role-${ROLE_B}`)).not.toBeChecked();

  // --- 4. Move the user from role A to role B --------------------------------
  await page.getByTestId(`user-role-${ROLE_B}`).click();
  await expectToast(page, "Role assigned");
  await page.getByTestId(`user-role-${ROLE_A}`).click();
  await expectToast(page, "Role unassigned");

  await openUser(page);
  await expect(page.getByTestId(`user-role-${ROLE_A}`)).not.toBeChecked();
  await expect(page.getByTestId(`user-role-${ROLE_B}`)).toBeChecked();

  // --- 5. Delete the user, then both roles -----------------------------------
  await page.getByTestId("user-delete").click();
  await page.getByTestId("user-delete-confirm").getByRole("button", { name: "Delete user" }).click();
  await expectToast(page, `Deleted user ${USER}`);

  await openPage(page, "Users");
  await expect(row(page, "users-table", USER)).toHaveCount(0);

  for (const role of [ROLE_A, ROLE_B]) {
    await openPage(page, "Roles");
    await row(page, "roles-table", role).click({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("role-name")).toHaveValue(role, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("role-delete").click();
    await page.getByTestId("role-delete-confirm").getByRole("button", { name: "Delete role" }).click();
    await expectToast(page, `Deleted role ${role}`);
  }

  await openPage(page, "Roles");
  // The list has loaded (built-in roles are always present) before the absence check.
  await expect(page.getByTestId("roles-table-row").first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(row(page, "roles-table", ROLE_A)).toHaveCount(0);
  await expect(row(page, "roles-table", ROLE_B)).toHaveCount(0);
});
