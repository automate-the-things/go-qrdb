/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Role detail against a live daemon (#1793): a role created in the UI with
 * two permissions is what the server stores; an edit of its permissions
 * reaches the server; Delete asks through the dialog, and once confirmed the
 * server no longer lists the role.
 */

import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const ROLE = "e2e-role-detail";

interface WireRole {
  id: string;
  name: string;
  tenant_id: string;
  permissions: string[];
}

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Loads the app shell fresh from the daemon and opens Roles. */
async function openRoles(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Roles", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create Role" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** The custom roles of the system tenant, as the server lists them. */
async function listRoles(request: APIRequestContext, adminUrl: string): Promise<WireRole[]> {
  const resp = await request.get(`${adminUrl}/roles/list?tenantID=system`);
  expect(resp.ok(), `GET /roles/list: ${resp.status()}`).toBeTruthy();
  return ((await resp.json()) as { roles: WireRole[] }).roles;
}

/** One role, read back from the server. */
async function getRole(
  request: APIRequestContext,
  adminUrl: string,
  id: string,
): Promise<WireRole> {
  const resp = await request.get(`${adminUrl}/roles/${encodeURIComponent(id)}`);
  expect(resp.ok(), `GET /roles/${id}: ${resp.status()}`).toBeTruthy();
  return (await resp.json()) as WireRole;
}

/**
 * Opens the first permission category with at least `n` permissions and
 * returns the checkboxes of its first `n` permissions with their names.
 */
async function permissionBoxes(
  page: Page,
  n: number,
): Promise<{ name: string; box: ReturnType<Page["locator"]> }[]> {
  const category = page
    .locator("details details")
    .filter({ has: page.locator("li").nth(n - 1) })
    .first();
  await category.locator("summary span").first().click();
  const items = category.locator("li");
  const out: { name: string; box: ReturnType<Page["locator"]> }[] = [];
  for (let i = 0; i < n; i++) {
    const item = items.nth(i);
    out.push({
      name: (await item.innerText()).trim(),
      box: item.locator('input[type="checkbox"]'),
    });
  }
  return out;
}

test("role detail create, read back, edit permissions, delete via dialog (UI ↔ live daemon)", async ({
  page,
  request,
}) => {
  test.setTimeout(120_000);
  expect(daemon).not.toBeNull();
  const adminUrl = daemon!.adminUrl;

  // --- 1. Create with two permissions -----------------------------------------
  await openRoles(page);
  await page.getByRole("button", { name: "Create Role" }).click();
  await expect(page.getByRole("heading", { name: "Create Role" })).toBeVisible();
  await page.getByPlaceholder("Enter role name").fill(ROLE);
  await expect(page.locator("#role-detail-tenant")).toHaveValue("system");
  const perms = await permissionBoxes(page, 2);
  for (const p of perms) await p.box.check();
  await page.getByRole("button", { name: "Create", exact: true }).click();
  await expect(page.getByText(`Role "${ROLE}" created`).last()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });

  const created = (await listRoles(request, adminUrl)).find((r) => r.name === ROLE);
  expect(created, "the server lists the created role").toBeDefined();
  const stored = await getRole(request, adminUrl, created!.id);
  expect(stored.tenant_id).toBe("system");
  expect([...stored.permissions].sort()).toEqual(perms.map((p) => p.name).sort());

  // --- 2. Edit: drop the second permission ------------------------------------
  await openRoles(page);
  await page.getByRole("cell", { name: ROLE, exact: true }).first().click();
  await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.getByPlaceholder("Enter role name")).toHaveValue(ROLE);
  const again = await permissionBoxes(page, 2);
  await expect(again[0]!.box).toBeChecked();
  await expect(again[1]!.box).toBeChecked();
  await again[1]!.box.uncheck();
  await page.getByRole("button", { name: "Save", exact: true }).click();
  await expect(page.getByText(`Role "${ROLE}" saved`).last()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  expect((await getRole(request, adminUrl, created!.id)).permissions).toEqual([again[0]!.name]);

  // --- 3. Delete: Cancel keeps it, Delete removes it --------------------------
  await openRoles(page);
  await page.getByRole("cell", { name: ROLE, exact: true }).first().click();
  await expect(page.getByPlaceholder("Enter role name")).toHaveValue(ROLE, {
    timeout: LOAD_TIMEOUT,
  });
  const dialog = page.getByTestId("role-delete-confirm");
  await page.getByTestId("role-delete").click();
  await expect(dialog).toBeVisible();
  await expect(dialog).toContainText(`Delete role ${ROLE}`);
  await page.getByTestId("role-delete-confirm-cancel").click();
  await expect(dialog).toBeHidden();
  expect((await listRoles(request, adminUrl)).some((r) => r.id === created!.id)).toBe(true);

  await page.getByTestId("role-delete").click();
  await page.getByTestId("role-delete-confirm-confirm").click();
  await expect(page.getByText(`Role "${ROLE}" deleted`).last()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await expect(page.getByRole("button", { name: "Create Role" })).toBeVisible();
  expect((await listRoles(request, adminUrl)).some((r) => r.id === created!.id)).toBe(false);
});
