// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * authorize-roundtrip.spec.ts (real-backend DOM tier — single node)
 *
 * Access > Authorize against a live qrdbd. The fixture runs the first-boot
 * ceremony and creates tenant acme; the Vite proxy then presents the
 * ceremony's system admin certificate, so the page asks as that admin. Each
 * question is asked on the page; the body the page sends to
 * POST /permissions/authorize is then sent again with daemonRequest as the
 * same admin, and the page must show the server's own `allowed` and
 * `reason`. The page never decides: a denial shows the server's reason, and
 * a question the server refuses shows the refused state, not Denied.
 *
 * Asking about another identity needs permissions:resolve in its tenant.
 * The system admin holds it in tenant system and not in acme, which no
 * built-in role of acme grants either: so a question about a system user is
 * answered and one about an acme user is refused.
 */

import { test, expect, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  daemonRequest,
  setProxyClientCert,
  UI_BASE_URL,
  type ClientCredential,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 20_000;
const SYSTEM = "system";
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
  setProxyClientCert(daemon.systemAdmin!);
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

/** Sends the same body to the server as the identity the page runs as. */
async function askServer(
  d: DomDaemon,
  body: unknown,
): Promise<{ status: number; json: unknown; text: string }> {
  return daemonRequest(d.adminUrl, "POST", "/permissions/authorize", body, d.systemAdmin);
}

/** The id of the built-in auditor role as cred sees it. */
async function auditorRoleId(d: DomDaemon, cred: ClientCredential): Promise<string> {
  const roles = await daemonRequest(d.adminUrl, "GET", "/roles/list", undefined, cred);
  expect(roles.status, roles.text).toBe(200);
  const auditor = (
    (roles.json as { roles?: { id: string; name: string; permissions?: string[] }[] } | null)
      ?.roles ?? []
  ).find((r) => r.name === "auditor");
  expect(auditor, `auditor role: ${roles.text.slice(0, 300)}`).toBeTruthy();
  expect(auditor!.permissions ?? []).not.toContain("roles:create");
  return auditor!.id;
}

test("the Authorize inspector shows the live node's own decisions (UI ↔ live daemon)", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));
  const d = daemon!;

  // A user of tenant system holding only the built-in auditor role.
  const auditorId = await auditorRoleId(d, d.systemAdmin!);
  const invite = await daemonRequest(
    d.adminUrl,
    "POST",
    "/users/invite",
    { username: AUDITOR, email: `${AUDITOR}@example.test`, roleIDs: [auditorId] },
    d.systemAdmin,
  );
  expect(invite.status, invite.text).toBeLessThan(300);

  await openAuthorize(page);
  const result = page.getByTestId("authorize-result");

  // --- The caller (identity empty) asks for an action the system admin holds ---
  const selfBody = await askOnPage(page, { resource: "roles", action: "list" });
  expect(selfBody).toEqual({ resource: "roles", action: "list" });
  const selfAnswer = await askServer(d, selfBody);
  expect(selfAnswer.status, selfAnswer.text).toBe(200);
  const self = selfAnswer.json as WireDecision;
  expect(self.allowed).toBe(true);
  await expect(result.getByText("Allowed", { exact: true })).toBeVisible();
  await expect(page.getByTestId("authorize-reason")).toHaveCount(0);
  await expect(page.getByTestId("authorize-error")).toHaveCount(0);
  await expect(page.getByTestId("authorize-asked")).toContainText("You (the signed-in identity)");

  // --- The auditor, by subject, tenant and role, for an action the role lacks ---
  const deniedBody = await askOnPage(page, {
    subject: AUDITOR,
    tenant: SYSTEM,
    roles: auditorId,
    resource: "roles",
    action: "create",
  });
  expect(deniedBody).toEqual({
    identity: { subject: AUDITOR, tenant_id: SYSTEM, roles: [auditorId] },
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
  await expect(page.getByTestId("authorize-asked")).toContainText(`${AUDITOR} in tenant ${SYSTEM}`);

  // --- A question the server refuses: the tenant admin of acme, where the
  // system admin does not hold permissions:resolve ---
  const refusedBody = await askOnPage(page, {
    subject: d.tenantAdmin!.username,
    tenant: TENANT,
    resource: "roles",
    action: "create",
  });
  const refusedAnswer = await askServer(d, refusedBody);
  expect(refusedAnswer.status, refusedAnswer.text).toBe(403);
  await expect(result.getByText("Question refused", { exact: true })).toBeVisible();
  await expect(page.getByTestId("authorize-error")).not.toBeEmpty();
  await expect(result.getByText("Denied", { exact: true })).toHaveCount(0);
  await expect(result.getByText("Allowed", { exact: true })).toHaveCount(0);
  await expect(page.getByTestId("authorize-reason")).toHaveCount(0);

  expect(errors).toEqual([]);
});
