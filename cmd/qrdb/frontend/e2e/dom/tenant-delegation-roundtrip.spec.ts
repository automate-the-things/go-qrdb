/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Tenant delegation policies against a live qrdbd (DOM tier).
 *
 * The delegation-policy API acts only on the caller's own tenant. The
 * tenant's own admin (its certificate presented by the Vite proxy) adds,
 * lists and deletes a policy from the tenant detail, each step checked
 * against the daemon's own answer. The system-tenant session is refused by
 * the server: the card shows the refusal, never an empty list, and offers
 * no add and no delete.
 *
 * Coverage: certs.putDelegationPolicy, certs.listDelegationPolicies,
 * certs.deleteDelegationPolicy.
 */
import { test, expect, type Page } from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  waitForHealthy,
  daemonRequest,
  setProxyClientCert,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const TENANT = "acme";
const POLICIES = "/certs/delegate/policies";
// certs:delegate is a tenant-only permission: RBAC refuses it to the system
// tenant before the service is reached.
const REFUSED = "tenant-only permission denied to system tenant";

let daemon: DomDaemon | null = null;

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Toast texts, to explain a failed wait. */
async function toasts(page: Page): Promise<string> {
  return JSON.stringify(await page.locator(".toast .alert").allInnerTexts());
}

/** Loads the app fresh from the daemon and opens the tenant's detail view. */
async function openTenantDetail(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.locator('aside button[title="Tenants"]')).toBeVisible({ timeout: 20_000 });
  await page.locator('aside button[title="Tenants"]').click();
  const main = page.locator("main");
  await expect(main.locator("table").getByText(TENANT, { exact: true }).first()).toBeVisible({ timeout: LOAD_TIMEOUT });
  await main.locator("table").getByText(TENANT, { exact: true }).first().click();
  await expect(page.getByRole("heading", { name: "Delegation Policies" })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** The principals of the caller's tenant's policies, as the daemon lists them to the tenant admin. */
async function serverPrincipals(d: DomDaemon): Promise<string[]> {
  const r = await daemonRequest(d.adminUrl, "GET", POLICIES, undefined, d.tenantAdmin);
  expect(r.status, r.text).toBe(200);
  const j = r.json as { policies?: { tenantID?: string; principal?: string }[] | null } | null;
  for (const p of j?.policies ?? []) {
    expect(p.tenantID).toBe(TENANT);
  }
  return (j?.policies ?? []).map((p) => p.principal ?? "").sort();
}

// The tenant's own admin manages the tenant's delegation policies: add,
// list and delete, each checked against the daemon's own answer, in both
// run modes (ruling 1350).
for (const mode of ["raft", "standalone"] as const) {
  test(`delegation policies: the tenant admin adds, lists and deletes one, ${mode} (UI ↔ live daemon)`, async ({
    page,
  }) => {
    const errors: string[] = [];
    page.on("pageerror", (err) => errors.push(err.message));
    daemon = await startDaemon({ seal: "none-committed", tenantAdmin: { tenant: TENANT }, mode });
    const d = daemon;
    expect(await serverPrincipals(d)).toEqual([]);

    // --- List: an empty list on a proven own-tenant page ----------------------------
    await openTenantDetail(page);
    await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
    await expect(page.getByText("No delegation policies.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("delegation-policies-error")).toHaveCount(0);

    // --- Add: the policy reaches the daemon and the table ----------------------------
    await page.getByTestId("delegation-policy-principal").fill("svc-ci");
    await page.getByTestId("delegation-policy-scope").fill("kv:get");
    await page.getByTestId("delegation-policy-ttl").fill("30m");
    await page.getByTestId("add-delegation-policy-btn").click();
    const table = page.getByTestId("delegation-policies-table");
    try {
      await expect(table).toContainText("svc-ci", { timeout: LOAD_TIMEOUT });
    } catch (err) {
      throw new Error(`add delegation policy: toasts ${await toasts(page)}\n${err}`, { cause: err });
    }
    await expect(table).toContainText("30m0s");
    expect(await serverPrincipals(d)).toEqual(["svc-ci"]);

    // --- List again: a fresh load shows what the daemon holds ------------------------
    await openTenantDetail(page);
    await expect(page.getByTestId("delegation-policies-table")).toContainText("svc-ci", { timeout: LOAD_TIMEOUT });

    // --- Delete: gone from the daemon and the table ----------------------------------
    await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "proven", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("delete-delegation-policy-btn").click();
    await page.locator("dialog").getByRole("button", { name: "Delete", exact: true }).click();
    await expect(page.getByText("No delegation policies.")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(await serverPrincipals(d)).toEqual([]);

    expect(errors).toEqual([]);
  });
}

// The system admin is of the system tenant, which the API refuses. Its page
// for acme is not proven its own, so the card says it can't confirm this is
// the caller's tenant and sends no delegation-policy request at all (ruling
// 1876, item 436): no list, no write, no form, no delete.
test("delegation policies: the system tenant's page says can't confirm and sends nothing (UI ↔ live daemon)", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));
  const policyRequests: string[] = [];
  page.on("request", (req) => {
    if (req.url().includes(POLICIES)) {
      policyRequests.push(`${req.method()} ${req.url()}`);
    }
  });
  daemon = await startDaemon({ seal: "none-committed", tenantAdmin: { tenant: TENANT } });
  const d = daemon;
  // The server would refuse this caller; the page must not ask it.
  const sys = await daemonRequest(d.adminUrl, "GET", POLICIES, undefined, d.systemAdmin);
  expect(sys.status, sys.text).toBe(403);
  expect(sys.text).toContain(REFUSED);
  await waitForHealthy(d);

  // The Vite proxy presents the system admin instead of the tenant admin.
  setProxyClientCert(d.systemAdmin!);
  await openTenantDetail(page);
  await expect(page.locator("[data-own-tenant]")).toHaveAttribute("data-own-tenant", "unproven", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("delegation-policies-not-own")).toHaveText("Can't confirm this is your tenant.");
  await expect(page.getByTestId("delegation-policies-error")).toHaveCount(0);
  await expect(page.getByText("No delegation policies.")).toHaveCount(0);
  await expect(page.getByTestId("delegation-policies-table")).toHaveCount(0);
  await expect(page.getByTestId("add-delegation-policy-form")).toHaveCount(0);
  await expect(page.getByTestId("delete-delegation-policy-btn")).toHaveCount(0);
  expect(policyRequests).toEqual([]);

  expect(errors).toEqual([]);
});
