/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Role detail (#1793), mocked desktop tier: what the create and edit forms
 * send, the locks on a system role, the delete dialog, and a server refusal.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

interface Call {
  method: string;
  args: unknown[];
}

const CATEGORIES = [
  { name: "Read Keys", group: "Key-Value", permissions: ["kv:read", "kv:list"] },
  { name: "Write Keys", group: "Key-Value", permissions: ["kv:write", "kv:delete"] },
];

/**
 * Opens Roles, serves a fixed permission catalogue and records every
 * Create, Update and Delete the role binding receives.
 */
async function openRoles(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.evaluate((categories) => {
    const w = window as unknown as {
      go: { main: { RoleBinding: Record<string, (...a: unknown[]) => Promise<unknown>> } };
      __roleCalls?: Call[];
    };
    const rb = w.go.main.RoleBinding;
    w.__roleCalls = [];
    rb.ListPermissions = async () => ({ categories });
    for (const method of ["Create", "Update", "Delete"]) {
      const original = rb[method]!.bind(rb);
      rb[method] = (...args: unknown[]) => {
        w.__roleCalls!.push({ method, args: JSON.parse(JSON.stringify(args)) as unknown[] });
        return original(...args);
      };
    }
  }, CATEGORIES);
  await page.locator("aside").getByText("Roles").click();
  await expect(page.getByRole("button", { name: "Create Role" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

async function calls(page: Page): Promise<Call[]> {
  return page.evaluate(() => [
    ...((window as unknown as { __roleCalls?: Call[] }).__roleCalls ?? []),
  ]);
}

/** Creates a role straight through the binding (not recorded as a UI call). */
async function seedRole(page: Page, name: string, permissions: string[]): Promise<string> {
  const id = await page.evaluate(
    async ({ n, p }) => {
      const w = window as unknown as {
        go: { main: { RoleBinding: { Create: (r: unknown) => Promise<{ id: string }> } } };
        __roleCalls?: Call[];
      };
      const r = await w.go.main.RoleBinding.Create({
        name: n,
        tenant_id: "default",
        permissions: p,
      });
      w.__roleCalls = [];
      return r.id;
    },
    { n: name, p: permissions },
  );
  // Reload the list so the seeded role shows.
  await page.locator("aside").getByRole("button", { name: "Home", exact: true }).click();
  await page.locator("aside").getByText("Roles").click();
  await expect(page.getByText(name, { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  return id;
}

/** Opens a permission category so its permissions can be ticked. */
async function openCategory(page: Page, name: string): Promise<void> {
  await page
    .locator("details details summary")
    .filter({ hasText: name })
    .locator("span")
    .first()
    .click();
}

test.describe("Role detail", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("create sends exactly the name, tenant and permissions", async ({ page }) => {
    await openRoles(page);
    await page.getByRole("button", { name: "Create Role" }).click();
    await expect(page.getByRole("heading", { name: "Create Role" })).toBeVisible();
    await page.getByPlaceholder("Enter role name").fill("  operator  ");
    await expect(page.locator("select#role-detail-tenant")).toHaveValue("default", {
      timeout: LOAD_TIMEOUT,
    });
    await openCategory(page, "Read Keys");
    await page.getByLabel("kv:read", { exact: true }).check();
    await page.getByLabel("kv:list", { exact: true }).check();
    await page.getByRole("button", { name: "Create", exact: true }).click();

    await expect(page.getByText('Role "operator" created')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByRole("button", { name: "Create Role" })).toBeVisible();
    const sent = await calls(page);
    expect(sent).toHaveLength(1);
    expect(sent[0]!.method).toBe("Create");
    const req = sent[0]!.args[0] as Record<string, unknown>;
    expect(Object.keys(req).sort()).toEqual(["name", "permissions", "tenant_id"]);
    expect(req.name).toBe("operator");
    expect(req.tenant_id).toBe("default");
    expect([...(req.permissions as string[])].sort()).toEqual(["kv:list", "kv:read"]);
  });

  test("edit sends the id, name and permissions", async ({ page }) => {
    await openRoles(page);
    const id = await seedRole(page, "editor", ["kv:read"]);
    await page.getByText("editor", { exact: true }).click();
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();
    await expect(page.getByPlaceholder("Enter role name")).toHaveValue("editor");
    await expect(page.getByTestId("role-metadata")).toBeVisible();
    await openCategory(page, "Write Keys");
    await page.getByLabel("kv:write", { exact: true }).check();
    await page.getByPlaceholder("Enter role name").fill("editor-2");
    await page.getByRole("button", { name: "Save", exact: true }).click();

    await expect(page.getByText('Role "editor-2" saved')).toBeVisible({ timeout: LOAD_TIMEOUT });
    const sent = await calls(page);
    expect(sent.map((c) => c.method)).toEqual(["Update"]);
    const req = sent[0]!.args[0] as Record<string, unknown>;
    expect(Object.keys(req).sort()).toEqual(["id", "name", "permissions"]);
    expect(req.id).toBe(id);
    expect(req.name).toBe("editor-2");
    expect([...(req.permissions as string[])].sort()).toEqual(["kv:read", "kv:write"]);
  });

  test("a system role's name is locked and it offers no delete", async ({ page }) => {
    await openRoles(page);
    const id = await seedRole(page, "builtin", ["kv:read"]);
    await page.evaluate((rid) => {
      const w = window as unknown as {
        go: { main: { RoleBinding: Record<string, (...a: unknown[]) => Promise<unknown>> } };
      };
      const rb = w.go.main.RoleBinding;
      const get = rb.Get!.bind(rb);
      rb.Get = async (...args: unknown[]) => {
        const role = (await get(...args)) as Record<string, unknown>;
        return args[0] === rid ? { ...role, system: true } : role;
      };
    }, id);
    await page.getByText("builtin", { exact: true }).click();
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();
    await expect(page.getByTestId("role-system")).toBeVisible();
    await expect(page.getByPlaceholder("Enter role name")).toBeDisabled();
    await expect(page.getByTestId("role-delete")).toHaveCount(0);
  });

  test("delete asks first: Cancel sends nothing, Delete sends one delete", async ({ page }) => {
    await openRoles(page);
    const id = await seedRole(page, "doomed", []);
    await page.getByText("doomed", { exact: true }).click();
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();

    const dialog = page.getByTestId("role-delete-confirm");
    await page.getByTestId("role-delete").click();
    await expect(dialog).toBeVisible();
    await expect(dialog.getByRole("heading", { name: "Delete role" })).toBeVisible();
    await expect(dialog).toContainText("Delete role doomed.");
    await page.getByTestId("role-delete-confirm-cancel").click();
    await expect(dialog).toBeHidden();
    expect(await calls(page)).toEqual([]);
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();

    await page.getByTestId("role-delete").click();
    await page.getByTestId("role-delete-confirm-confirm").click();
    await expect(page.getByText('Role "doomed" deleted')).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByRole("button", { name: "Create Role" })).toBeVisible();
    expect(await calls(page)).toEqual([{ method: "Delete", args: [id] }]);
    await expect(page.getByText("doomed", { exact: true })).toHaveCount(0);
  });

  test("a server refusal shows its message and keeps the form", async ({ page }) => {
    await openRoles(page);
    await seedRole(page, "sticky", []);
    await page.getByText("sticky", { exact: true }).click();
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();

    await injectError(page, "RoleBinding.Delete", "role still assigned");
    await page.getByTestId("role-delete").click();
    await page.getByTestId("role-delete-confirm-confirm").click();
    await expect(page.locator('[role="alert"]').last()).toContainText("role still assigned");
    await expect(page.getByTestId("role-delete-confirm")).toBeHidden();
    await expect(page.getByRole("heading", { name: "Edit Role" })).toBeVisible();
    await clearError(page, "RoleBinding.Delete");

    await injectError(page, "RoleBinding.Update", "permission denied: roles:update");
    await page.getByRole("button", { name: "Save", exact: true }).click();
    await expect(page.locator('[role="alert"]').last()).toContainText(
      "permission denied: roles:update",
    );
    await expect(page.getByPlaceholder("Enter role name")).toHaveValue("sticky");
    await clearError(page, "RoleBinding.Update");
  });
});
