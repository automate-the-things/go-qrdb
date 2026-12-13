// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * groups-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Drives Access > Groups against a live qrdbd (seal "none", auth off, so the
 * harness runs as the system-tenant admin), and checks each step on the
 * node over REST rather than in the view's own state:
 *
 *   1. Create a group holding a role of the system tenant.
 *   2. Add a user of the same tenant as a member, then remove it.
 *   3. Edit the description.
 *   4. Delete the group after the confirmation; the node lists it no more.
 *
 * IDs are Snowflakes above 2^53, so they are compared as strings.
 */

import { test, expect, type Page } from "@playwright/test";
import {
  daemonRequest,
  startDaemon,
  stopDaemon,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const TENANT = "system";
const ROLE = "e2e-group-role";
const GROUP = "e2e-oncall";
const USER = "e2e-group-member";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Sends a REST request to the node and fails the test on a refusal. */
async function api(method: string, path: string, body?: unknown): Promise<string> {
  const resp = await daemonRequest(daemon!.adminUrl, method, path, body);
  expect(resp.status, `${method} ${path}: ${resp.status} ${resp.text}`).toBeLessThan(300);
  return resp.text;
}

/** The value of the first "id" field of a JSON body, kept as a string. */
function idOf(text: string): string {
  // Ids are numbers on some resources and UUID strings on others (roles).
  const m = /"id":"?([^",}]+)"?/.exec(text);
  expect(m, `no id in ${text}`).not.toBeNull();
  return m![1]!;
}

/** The node's groups of the tenant, by ID with their description. */
async function serverGroups(): Promise<{ id: string; name: string; description?: string }[]> {
  const text = await api("GET", `/groups/list?tenantID=${TENANT}`);
  const body = JSON.parse(text.replace(/"id":(\d+)/g, '"id":"$1"')) as {
    groups?: { id: string; name: string; description?: string }[];
  };
  return body.groups ?? [];
}

/** The node's members of the group, by user ID. */
async function serverMembers(groupId: string): Promise<string[]> {
  const text = await api("GET", `/groups/members?groupID=${groupId}`);
  const body = JSON.parse(text.replace(/"userID":(\d+)/g, '"userID":"$1"')) as {
    members?: { userID: string }[];
  };
  return (body.members ?? []).map((m) => String(m.userID));
}

/** Expects the success toast with the given text, naming any error toast on a miss. */
async function expectToast(page: Page, text: string): Promise<void> {
  try {
    await expect(
      page.locator(".toast .alert.alert-success").filter({ hasText: text }).last(),
    ).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
  } catch (err) {
    const errors = await page.locator(".toast .alert-error").allInnerTexts();
    throw new Error(`expected toast "${text}"; error toasts: ${JSON.stringify(errors)}\n${err}`, {
      cause: err,
    });
  }
}

/** Loads the app shell fresh from the node and opens Access > Groups. */
async function openGroups(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Groups", exact: true }).click();
  await expect(page.getByTestId("groups-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Opens the group's detail sheet from the list. */
async function openGroup(page: Page): Promise<void> {
  await page.getByTestId("groups-table").getByRole("cell", { name: GROUP, exact: true }).click();
  await expect(page.getByTestId("group-detail-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("group-name")).toHaveValue(GROUP);
}

test("groups create, member add/remove, edit, delete round-trip (UI ↔ live daemon)", async ({
  page,
}) => {
  // Several page loads against a live daemon: past the 30 s default.
  test.setTimeout(120_000);
  expect(daemon).not.toBeNull();

  const roleId = idOf(
    await api("POST", "/roles", { name: ROLE, tenant_id: TENANT, permissions: ["databases:read"] }),
  );
  const userId = idOf(
    await api("POST", "/users", {
      username: USER,
      email: `${USER}@example.test`,
      tenant_id: TENANT,
      role_ids: [],
    }),
  );

  // --- 1. Create the group with the role --------------------------------------
  await openGroups(page);
  await page.getByTestId("groups-create").click();
  await expect(page.getByTestId("group-create-sheet")).toBeVisible();
  await page.getByTestId("group-tenant").selectOption(TENANT);
  await page.getByTestId("group-name").fill(GROUP);
  await page.getByTestId("group-description").fill("Pager rota");
  const role = page.getByTestId(`group-role-${ROLE}`);
  await expect(role).toBeVisible({ timeout: LOAD_TIMEOUT });
  await role.click();
  await expect(role).toHaveAttribute("aria-checked", "true");
  await page.getByTestId("group-save").click();
  await expectToast(page, `Group "${GROUP}" created`);

  const listed = (await serverGroups()).find((g) => g.name === GROUP);
  expect(listed, `group ${GROUP} on the node`).toBeDefined();
  const groupId = listed!.id;
  expect(await api("GET", `/groups/${groupId}`)).toContain(roleId);

  // --- 2. Add the user, then remove it ----------------------------------------
  await openGroups(page);
  await openGroup(page);
  const members = page.getByTestId("group-members");
  await expect(members.getByTestId("group-members-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("group-member-user").selectOption({ label: USER });
  await expect(page.getByTestId("group-member-user")).toHaveValue(userId);
  await page.getByTestId("group-member-add").click();
  await expectToast(page, `${USER} added to group "${GROUP}"`);
  await expect(members.getByRole("cell", { name: USER, exact: true })).toBeVisible();
  expect(await serverMembers(groupId)).toEqual([userId]);

  await members.getByRole("button", { name: `Remove ${USER}` }).click();
  await expectToast(page, `${USER} removed from group "${GROUP}"`);
  await expect(members.getByTestId("group-members-empty")).toBeVisible();
  expect(await serverMembers(groupId)).toEqual([]);

  // --- 3. Edit the description ------------------------------------------------
  await page.getByTestId("group-description").fill("Weekend pager rota");
  await page.getByTestId("group-save").click();
  await expectToast(page, `Group "${GROUP}" saved`);
  expect((await serverGroups()).find((g) => g.id === groupId)?.description).toBe(
    "Weekend pager rota",
  );

  // A reload shows the description the node holds.
  await openGroups(page);
  await openGroup(page);
  await expect(page.getByTestId("group-description")).toHaveValue("Weekend pager rota");
  await expect(page.getByTestId(`group-role-${ROLE}`)).toHaveAttribute("aria-checked", "true");

  // --- 4. Delete the group ----------------------------------------------------
  await page.getByTestId("group-delete").click();
  await expect(page.getByTestId("group-delete-confirm")).toContainText(`Delete group "${GROUP}"`);
  await page.getByTestId("group-delete-confirm-confirm").click();
  await expectToast(page, `Group "${GROUP}" deleted`);
  await expect(page.getByTestId("group-detail-sheet")).toHaveCount(0);

  expect((await serverGroups()).some((g) => g.id === groupId)).toBe(false);
  await openGroups(page);
  await expect(page.getByTestId("groups-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
});
