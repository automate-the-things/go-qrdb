// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The signed-in tenant's own delegation policies (web mode), on the tenants
 * page: the server lists and writes only the caller's tenant, so the panel
 * is the caller's and the form is always shown. It lists the policies from
 * /certs/delegate/policies, puts one with {principal, scope, ttl}, deletes
 * one by its principal after a confirm, and creates the first one from an
 * empty list. A refused put surfaces the server's error.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

interface Seen {
  method: string;
  path: string;
  body: string;
}

interface Policy {
  tenantID: string;
  principal: string;
  scope: string[];
  ttl: string;
}

const QUICBAAS: Policy = { tenantID: "default", principal: "svc-quicbaas", scope: ["users:read"], ttl: "1h0m0s" };

async function mockDelegation(page: Page, initial: Policy[] = [QUICBAAS]): Promise<Seen[]> {
  const seen: Seen[] = [];
  let policies = [...initial];
  await page.route("**/certs/delegate/policies**", (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    seen.push({ method: req.method(), path, body: req.postData() ?? "" });
    if (req.method() === "DELETE") {
      policies = policies.filter((p) => `/certs/delegate/policies/${encodeURIComponent(p.principal)}` !== path);
      void route.fulfill({ status: 204 });
      return;
    }
    if (req.method() === "POST") {
      const b = JSON.parse(req.postData() ?? "{}") as { principal: string; scope: string[] };
      const p = { tenantID: "default", principal: b.principal, scope: b.scope, ttl: "30m0s" };
      policies = [...policies.filter((q) => q.principal !== p.principal), p];
      void route.fulfill({ status: 201, contentType: "application/json", body: JSON.stringify(p) });
      return;
    }
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ policies }) });
  });
  return seen;
}

test.describe("Web mode - delegation policies", () => {
  test("lists, puts and deletes the signed-in tenant's delegation policies", async ({ page }) => {
    const seen = await mockDelegation(page);
    await page.goto("/#/access/tenants");
    const panel = page.getByTestId("delegation-policies");
    await expect(panel.getByText("Policies you create apply to your own tenant", { exact: false })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    const table = page.getByTestId("delegation-table");
    await expect(table.getByText("svc-quicbaas")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("1h0m0s")).toBeVisible();

    await page.getByTestId("delegation-save").click();
    await expect(page.getByText("Enter the service principal the policy is for.")).toBeVisible();
    expect(seen.filter((s) => s.method === "POST")).toHaveLength(0);

    await page.getByTestId("delegation-principal").fill("svc-xkms");
    await page.getByTestId("delegation-scope").fill("roles:read, users:read");
    await page.getByTestId("delegation-ttl").fill("30m");
    await page.getByTestId("delegation-save").click();
    await expect(table.getByText("svc-xkms")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(JSON.parse(seen.find((s) => s.method === "POST")!.body)).toEqual({
      principal: "svc-xkms",
      scope: ["roles:read", "users:read"],
      ttl: "30m",
    });

    await page.getByRole("button", { name: "Delete the policy for svc-quicbaas" }).click();
    const dialog = page.getByTestId("delegation-delete-confirm");
    await expect(dialog).toBeVisible();
    expect(seen.filter((s) => s.method === "DELETE")).toHaveLength(0);
    await dialog.getByRole("button", { name: "Delete policy" }).click();
    await expect(table.getByText("svc-quicbaas")).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    expect(seen.filter((s) => s.method === "DELETE").map((s) => s.path)).toEqual(["/certs/delegate/policies/svc-quicbaas"]);
  });

  test("creates the first policy from an empty list", async ({ page }) => {
    const seen = await mockDelegation(page, []);
    await page.goto("/#/access/tenants");
    await expect(page.getByTestId("delegation-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("delegation-save")).toBeVisible();
    await page.getByTestId("delegation-principal").fill("svc-first");
    await page.getByTestId("delegation-scope").fill("users:read");
    await page.getByTestId("delegation-save").click();
    await expect(page.getByTestId("delegation-table").getByText("svc-first")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("delegation-empty")).toHaveCount(0);
    expect(JSON.parse(seen.find((s) => s.method === "POST")!.body)).toEqual({ principal: "svc-first", scope: ["users:read"] });
  });

  test("a refused put shows the server's error and lists nothing new", async ({ page }) => {
    await mockDelegation(page, []);
    await page.route("**/certs/delegate/policies", (route) => {
      if (route.request().method() !== "POST") {
        void route.fallback();
        return;
      }
      void route.fulfill({ status: 403, contentType: "application/json", body: JSON.stringify({ error: "certs:delegate required" }) });
    });
    await page.goto("/#/access/tenants");
    await expect(page.getByTestId("delegation-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("delegation-principal").fill("svc-denied");
    await page.getByTestId("delegation-save").click();
    await expect(page.getByText("certs:delegate required", { exact: false })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("delegation-table")).toHaveCount(0);
  });

  test("the tenant sheet has no delegation tab", async ({ page }) => {
    await mockDelegation(page);
    await page.route("**/v1/tenants/default", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ id: "default", name: "Default", isolation_type: "shared", created_at: "2026-01-01T00:00:00Z" }),
      });
    });
    await page.goto("/#/access/tenants?sheet=tenant-default");
    const sheet = page.getByTestId("tenant-sheet");
    await expect(sheet.getByRole("tab", { name: "Details" })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(sheet.getByRole("tab", { name: "Delegation" })).toHaveCount(0);
  });
});
