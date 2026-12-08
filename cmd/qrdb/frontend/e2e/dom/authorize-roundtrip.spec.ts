// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * authorize-roundtrip.spec.ts (real-backend DOM tier — single node)
 *
 * Access > Authorize against a live qrdbd. The fixture boots a fresh node
 * whose Vite proxy presents a tenant admin's client certificate
 * (dom-daemon.ts `tenantAdmin`), so the page asks as that admin. Each
 * question is asked on the page; the body the page sends to
 * POST /permissions/authorize is then sent again with daemonRequest as the
 * same admin, and the page must show the server's own `allowed` and
 * `reason`. The page never decides: a denial shows the server's reason, and
 * a question the server refuses shows the refused state, not Denied.
 */

import { test, expect, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  daemonRequest,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 20_000;
const TENANT = "acme";
const AUDITOR = "audra";

/** The wire shape of the server's answer to POST /permissions/authorize. */
interface WireDecision {
  allowed: boolean;
  reason?: string;
}

interface Question {
  subject?: string;
  tenant?: string;
  roles?: string;
  resource: string;
  action: string;
}

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none-committed", tenantAdmin: { tenant: TENANT } });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Opens Access > Authorize by its deep link. */
async function openAuthorize(page: Page): Promise<void> {
  await page.goto(`${UI_BASE_URL}#/access/authorize`);
  await expect(page.getByTestId("authorize-form")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/**
 * Asks the question on the page and returns the JSON body the page sent to
 * POST /permissions/authorize, once the page shows its answer.
 */
async function askOnPage(page: Page, q: Question): Promise<unknown> {
  await page.getByTestId("authorize-subject").fill(q.subject ?? "");
  await page.getByTestId("authorize-tenant").fill(q.tenant ?? "");
  await page.getByTestId("authorize-roles").fill(q.roles ?? "");
  await page.getByTestId("authorize-resource").fill(q.resource);
  await page.getByTestId("authorize-action").fill(q.action);
  const sent = page.waitForRequest(
    (r) => r.method() === "POST" && new URL(r.url()).pathname.endsWith("/permissions/authorize"),
  );
  await page.getByTestId("authorize-submit").click();
  const body = (await sent).postDataJSON() as unknown;
  await expect(page.getByTestId("authorize-result")).toBeVisible({ timeout: LOAD_TIMEOUT });
  return body;
}

/** Sends the same body to the server as the tenant admin the page runs as. */
async function askServer(
  d: DomDaemon,
  body: unknown,
): Promise<{ status: number; json: unknown; text: string }> {
  return daemonRequest(d.adminUrl, "POST", "/permissions/authorize", body, d.tenantAdmin);
}

test("the Authorize inspector shows the live node's own decisions (UI ↔ live daemon)", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));
  const d = daemon!;
  const admin = d.tenantAdmin!;

  // A user holding only the built-in auditor role, created over REST.
  const roles = await daemonRequest(d.adminUrl, "GET", "/roles/list", undefined, admin);
  expect(roles.status, roles.text).toBe(200);
  const auditor = (
    (roles.json as { roles?: { id: string; name: string; permissions?: string[] }[] } | null)
      ?.roles ?? []
  ).find((r) => r.name === "auditor");
  expect(auditor, `auditor role in tenant ${TENANT}: ${roles.text.slice(0, 300)}`).toBeTruthy();
  expect(auditor!.permissions ?? []).not.toContain("roles:create");
  const invite = await daemonRequest(
    d.adminUrl,
    "POST",
    "/users/invite",
    { username: AUDITOR, email: `${AUDITOR}@example.test`, roleIDs: [auditor!.id] },
    admin,
  );
  expect(invite.status, invite.text).toBeLessThan(300);

  // No built-in role holds permissions:resolve, which asking about another
  // identity needs: the tenant admin grants it to itself in a role of the
  // tenant's own.
  const resolver = await daemonRequest(
    d.adminUrl,
    "POST",
    "/roles",
    { name: `${TENANT}-resolver`, tenant_id: TENANT, permissions: ["permissions:resolve"] },
    admin,
  );
  expect(resolver.status, resolver.text).toBeLessThan(300);
  const users = await daemonRequest(d.adminUrl, "GET", "/users/list", undefined, admin);
  expect(users.status, users.text).toBe(200);
  const userList = JSON.parse(users.text.replace(/"id":(\d+)/g, '"id":"$1"')) as {
    users?: { id: string; username: string }[];
  };
  const adminUser = (userList.users ?? []).find((u) => u.username === admin.username);
  expect(
    adminUser,
    `tenant admin ${admin.username} in /users/list: ${users.text.slice(0, 300)}`,
  ).toBeTruthy();
  const assigned = await daemonRequest(
    d.adminUrl,
    "POST",
    "/roles/assign",
    { user_id: adminUser!.id, role_id: (resolver.json as { id: string }).id },
    admin,
  );
  expect(assigned.status, assigned.text).toBe(200);

  await openAuthorize(page);
  const result = page.getByTestId("authorize-result");

  // --- The caller (identity empty) asks for an action the tenant admin holds ---
  const selfBody = await askOnPage(page, { resource: "roles", action: "list" });
  expect(selfBody).toEqual({ resource: "roles", action: "list" });
  const selfAnswer = await askServer(d, selfBody);
  expect(selfAnswer.status, selfAnswer.text).toBe(200);
  const self = selfAnswer.json as WireDecision;
  expect(self.allowed).toBe(true);
  await expect(result.getByText("Allowed", { exact: true })).toBeVisible();
  await expect(page.getByTestId("authorize-reason")).toHaveCount(0);
  expect(self.reason ?? "").toBe("");
  await expect(page.getByTestId("authorize-error")).toHaveCount(0);
  await expect(page.getByTestId("authorize-asked")).toContainText("You (the signed-in identity)");

  // --- The auditor, by subject, tenant and role, for an action the role lacks ---
  const deniedBody = await askOnPage(page, {
    subject: AUDITOR,
    tenant: TENANT,
    roles: auditor!.id,
    resource: "roles",
    action: "create",
  });
  expect(deniedBody).toEqual({
    identity: { subject: AUDITOR, tenant_id: TENANT, roles: [auditor!.id] },
    resource: "roles",
    action: "create",
  });
  const deniedAnswer = await askServer(d, deniedBody);
  expect(deniedAnswer.status, deniedAnswer.text).toBe(200);
  const denied = deniedAnswer.json as WireDecision;
  expect(denied.allowed).toBe(false);
  expect(denied.reason ?? "").not.toBe("");
  await expect(result.getByText("Denied", { exact: true })).toBeVisible();
  await expect(result.getByText("Allowed", { exact: true })).toHaveCount(0);
  await expect(page.getByTestId("authorize-reason")).toHaveText(denied.reason!);
  await expect(page.getByTestId("authorize-error")).toHaveCount(0);

  // --- A question the server refuses: another tenant, where the admin cannot resolve ---
  const refusedBody = await askOnPage(page, {
    subject: AUDITOR,
    tenant: "other-tenant",
    resource: "roles",
    action: "create",
  });
  const refusedAnswer = await askServer(d, refusedBody);
  expect(refusedAnswer.status, refusedAnswer.text).toBeGreaterThanOrEqual(400);
  await expect(result.getByText("Question refused", { exact: true })).toBeVisible();
  await expect(page.getByTestId("authorize-error")).not.toBeEmpty();
  await expect(result.getByText("Denied", { exact: true })).toHaveCount(0);
  await expect(result.getByText("Allowed", { exact: true })).toHaveCount(0);
  await expect(page.getByTestId("authorize-reason")).toHaveCount(0);

  expect(errors).toEqual([]);
});
