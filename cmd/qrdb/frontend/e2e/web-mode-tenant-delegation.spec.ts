// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The tenant sheet's delegation tab (web mode): it lists the caller
 * tenant's standing delegation policies from /certs/delegate/policies, puts
 * one with {principal, scope, ttl} and deletes one by its principal after a
 * confirm.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

interface Seen {
  method: string;
  path: string;
  body: string;
}

async function mockDelegation(page: Page): Promise<Seen[]> {
  const seen: Seen[] = [];
  let policies = [{ tenantID: "default", principal: "svc-quicbaas", scope: ["users:read"], ttl: "1h0m0s" }];
  await page.route("**/v1/tenants/default", (route) => {
    void route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({ id: "default", name: "Default", isolation_type: "shared", created_at: "2026-01-01T00:00:00Z" }),
    });
  });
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
      policies = [...policies, p];
      void route.fulfill({ status: 201, contentType: "application/json", body: JSON.stringify(p) });
      return;
    }
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ policies }) });
  });
  return seen;
}

async function openDelegation(page: Page): Promise<void> {
  await page.goto("/#/access/tenants?sheet=tenant-default");
  const sheet = page.getByTestId("tenant-sheet");
  await sheet.getByRole("tab", { name: "Delegation" }).click({ timeout: LOAD_TIMEOUT });
}

test.describe("Web mode - tenant delegation policies", () => {
  test("lists, puts and deletes the tenant's delegation policies", async ({ page }) => {
    const seen = await mockDelegation(page);
    await openDelegation(page);
    const table = page.getByTestId("tenant-delegation-table");
    await expect(table.getByText("svc-quicbaas")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("1h0m0s")).toBeVisible();

    await page.getByTestId("tenant-delegation-save").click();
    await expect(page.getByText("Enter the service principal the policy is for.")).toBeVisible();
    expect(seen.filter((s) => s.method === "POST")).toHaveLength(0);

    await page.getByTestId("tenant-delegation-principal").fill("svc-xkms");
    await page.getByTestId("tenant-delegation-scope").fill("roles:read, users:read");
    await page.getByTestId("tenant-delegation-ttl").fill("30m");
    await page.getByTestId("tenant-delegation-save").click();
    await expect(table.getByText("svc-xkms")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(JSON.parse(seen.find((s) => s.method === "POST")!.body)).toEqual({
      principal: "svc-xkms",
      scope: ["roles:read", "users:read"],
      ttl: "30m",
    });

    await page.getByRole("button", { name: "Delete the policy for svc-quicbaas" }).click();
    const dialog = page.getByTestId("tenant-delegation-delete-confirm");
    await expect(dialog).toBeVisible();
    expect(seen.filter((s) => s.method === "DELETE")).toHaveLength(0);
    await dialog.getByRole("button", { name: "Delete policy" }).click();
    await expect(table.getByText("svc-quicbaas")).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    expect(seen.filter((s) => s.method === "DELETE").map((s) => s.path)).toEqual(["/certs/delegate/policies/svc-quicbaas"]);
  });

  test("another tenant's sheet is read-only: the caller's own policies are not shown there", async ({ page }) => {
    const seen = await mockDelegation(page);
    await page.route("**/v1/tenants/acme", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ id: "acme", name: "Acme", isolation_type: "shared", created_at: "2026-01-01T00:00:00Z" }),
      });
    });
    await page.goto("/#/access/tenants?sheet=tenant-acme");
    await page.getByTestId("tenant-sheet").getByRole("tab", { name: "Delegation" }).click({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-delegation-other")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-delegation-table")).toHaveCount(0);
    await expect(page.getByTestId("tenant-delegation-save")).toHaveCount(0);
    await expect(page.getByText("svc-quicbaas")).toHaveCount(0);
    expect(seen.filter((s) => s.method !== "GET")).toHaveLength(0);
  });

  test("an unconfirmed caller tenant does not enable delegation", async ({ page }) => {
    await mockDelegation(page);
    await page.route("**/certs/delegate/policies**", (route) => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ policies: [] }) });
    });
    await openDelegation(page);
    await expect(page.getByTestId("tenant-delegation-other")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("tenant-delegation-save")).toHaveCount(0);
  });
});
