// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * users-lifecycle-lookup-roundtrip.spec.ts (real-backend DOM tier, #1892)
 *
 * Drives the Users admin view against a live qrdbd (committed "none"
 * barrier initialized through /v1/ceremony/initialize, auth off →
 * system-admin context) and checks every change on the server:
 *
 *   1. A pending user seeded over REST is found by username and by email
 *      through the UserManager lookup; an unknown name says nobody matched.
 *   2. Activate moves it pending → active.
 *   3. Suspend asks first (Cancel changes nothing), then moves it
 *      active → suspended; Unsuspend moves it back to active.
 *   After each step the server's lifecycle, the badge and a toast agree.
 */

import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  UI_BASE_URL,
  waitForHealthy,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

const USERNAME = "pending-bob";
const EMAIL = "pending.bob@example.com";

let daemon: DomDaemon | null = null;

test.beforeEach(async ({ request }) => {
  daemon = await startDaemon({ seal: "none-committed" });
  const resp = await request.post(`${daemon.adminUrl}/v1/ceremony/initialize`, {
    data: { so_pin: "users-lifecycle-so-pin", user_pin: "users-lifecycle-user-pin", admin_generate: true },
  });
  expect(resp.ok(), `ceremony initialize: ${resp.status()} ${await resp.text()}`).toBeTruthy();
  await waitForHealthy(daemon);
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Waits for a toast of the given kind whose text contains `text`. */
async function expectToast(
  page: Page,
  kind: "success" | "error" | "warning" | "info",
  text: string | RegExp,
): Promise<void> {
  await expect(
    page.locator(`.toast .alert.alert-${kind}`).filter({ hasText: text }).last(),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** Loads the app shell and opens the Users admin view. */
async function openUsersView(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Users", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create User" })).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Looks a user up through the UserManager username/email form. */
async function lookUp(page: Page, query: string, by: "username" | "email" = "username"): Promise<void> {
  await page.getByTestId("user-lookup-by").selectOption(by);
  await page.getByTestId("user-lookup-input").fill(query);
  await page.getByTestId("user-lookup-submit").click();
}

/** Reads one user's lifecycle from the live server. */
async function serverLifecycle(
  request: APIRequestContext,
  adminUrl: string,
  id: string,
): Promise<string | undefined> {
  const resp = await request.get(`${adminUrl}/users/${encodeURIComponent(id)}`);
  expect(resp.ok(), `GET /users/${id}: ${resp.status()}`).toBeTruthy();
  return ((await resp.json()) as { lifecycle?: string }).lifecycle;
}

test("lookup by username/email, activate, suspend and unsuspend round-trip (UI ↔ live daemon)", async ({
  page,
  request,
}) => {
  const adminUrl = daemon!.adminUrl;

  // Seed a pending account, as an invitation would leave it.
  const created = await request.post(`${adminUrl}/users`, {
    data: { username: USERNAME, email: EMAIL, tenant_id: "default", role_ids: [], lifecycle: "pending" },
    headers: { "Content-Type": "application/json" },
  });
  expect(created.ok(), `POST /users: ${created.status()} ${await created.text()}`).toBeTruthy();
  const id = String(((await created.json()) as { id: string | number }).id);
  expect(await serverLifecycle(request, adminUrl, id)).toBe("pending");

  await openUsersView(page);

  // 1. An unknown username: the form says nobody matched and how to fix it.
  await lookUp(page, "nobody-here");
  await expect(page.getByTestId("user-lookup-not-found")).toContainText(
    'No user with username "nobody-here"',
    { timeout: LOAD_TIMEOUT },
  );

  // By email: opens the user.
  await lookUp(page, EMAIL, "email");
  await expect(page.getByRole("heading", { name: "Edit User" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("user-lifecycle-badge")).toContainText(/pending/i);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create User" })).toBeVisible({ timeout: LOAD_TIMEOUT });

  // By username: opens the same user.
  await lookUp(page, USERNAME);
  await expect(page.getByRole("heading", { name: "Edit User" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  const badge = page.getByTestId("user-lifecycle-badge");
  await expect(badge).toContainText(/pending/i);

  // 2. Activate: pending → active.
  await expect(page.getByTestId("user-suspend")).toHaveCount(0);
  await page.getByTestId("user-activate").click();
  await expectToast(page, "success", `User "${USERNAME}" activated`);
  await expect(badge).toContainText(/active/i);
  expect(await serverLifecycle(request, adminUrl, id)).toBe("active");
  await expect(page.getByTestId("user-activate")).toHaveCount(0);

  // 3. Suspend asks first; Cancel leaves the account active.
  await page.getByTestId("user-suspend").click();
  const dialog = page.getByTestId("user-suspend-dialog");
  await expect(dialog).toBeVisible();
  await expect(dialog).toContainText(`Suspend "${USERNAME}"?`);
  await page.getByTestId("user-suspend-dialog-cancel").click();
  await expect(dialog).toBeHidden();
  expect(await serverLifecycle(request, adminUrl, id)).toBe("active");

  // Confirm: active → suspended.
  await page.getByTestId("user-suspend").click();
  await page.getByTestId("user-suspend-dialog-confirm").click();
  await expectToast(page, "success", `User "${USERNAME}" suspended`);
  await expect(badge).toContainText(/suspended/i);
  expect(await serverLifecycle(request, adminUrl, id)).toBe("suspended");

  // Unsuspend: suspended → active.
  await page.getByTestId("user-unsuspend").click();
  await expectToast(page, "success", `User "${USERNAME}" unsuspended`);
  await expect(badge).toContainText(/active/i);
  expect(await serverLifecycle(request, adminUrl, id)).toBe("active");
  await expect(page.getByTestId("user-unsuspend")).toHaveCount(0);
});

test("lookup of an email-shaped username finds that account, not the one whose email it is (UI ↔ live daemon)", async ({
  page,
  request,
}) => {
  const adminUrl = daemon!.adminUrl;
  // The account store takes usernames holding an "@" independently of the
  // email: this one's username looks like another account's email.
  const shaped = { username: "carol@example.com", email: "carol.real@example.org" };
  const other = { username: "carol-other", email: "carol@example.com" };
  for (const u of [shaped, other]) {
    const resp = await request.post(`${adminUrl}/users`, {
      data: { ...u, tenant_id: "default", role_ids: [], lifecycle: "active" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.ok(), `POST /users ${u.username}: ${resp.status()} ${await resp.text()}`).toBeTruthy();
  }

  await openUsersView(page);

  // By username: the email-shaped username opens its own account.
  await lookUp(page, shaped.username, "username");
  await expect(page.getByRole("heading", { name: "Edit User" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("user-email")).toHaveValue(shaped.email);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create User" })).toBeVisible({ timeout: LOAD_TIMEOUT });

  // By email: the same text opens the account whose email it is.
  await lookUp(page, other.email, "email");
  await expect(page.getByRole("heading", { name: "Edit User" })).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("user-email")).toHaveValue(other.email);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create User" })).toBeVisible({ timeout: LOAD_TIMEOUT });

  // By email, a username that is not an email on file: not found, and the
  // message names the index searched.
  await lookUp(page, shaped.username.replace("carol@", "nobody@"), "email");
  await expect(page.getByTestId("user-lookup-not-found")).toContainText('No user with email "nobody@example.com"', {
    timeout: LOAD_TIMEOUT,
  });
});
