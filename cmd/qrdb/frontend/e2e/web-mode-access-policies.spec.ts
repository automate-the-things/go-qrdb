// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The ABAC policies page and the permissions inspector (web mode): the list
 * reads /v1/abac/policies, a policy opens as a sheet with its JSON document
 * (deep link ?sheet=policy-<name>), create sends the document verbatim, delete asks
 * first; the inspector POSTs /permissions/authorize and shows the decision.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const POLICY = {
  apiVersion: "abac.qrdb.io/v1",
  kind: "Policy",
  metadata: { name: "ops-read", tenant: "default", labels: { team_name: "ops" }, priority: 10 },
  spec: {
    subjects: { roles: ["operator"] },
    rules: [{ name: "read-kv", effect: "allow", actions: ["kv:read"], resources: ["kv/ops/*"] }],
  },
};

interface Seen {
  method: string;
  path: string;
  body: string;
}

async function mockPolicies(page: Page): Promise<Seen[]> {
  const seen: Seen[] = [];
  await page.route("**/v1/tenants/list", (route) => {
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [], total: 0 }) });
  });
  await page.route("**/v1/abac/policies**", (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    seen.push({ method: req.method(), path, body: req.postData() ?? "" });
    if (req.method() === "DELETE") {
      void route.fulfill({ status: 204 });
      return;
    }
    const body = path === "/v1/abac/policies" && req.method() === "GET" ? { policies: [POLICY] } : POLICY;
    void route.fulfill({ status: req.method() === "POST" ? 201 : 200, contentType: "application/json", body: JSON.stringify(body) });
  });
  return seen;
}

async function openNav(page: Page, label: string): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText(label, { exact: true }).click();
}

test.describe("Web mode - ABAC policies", () => {
  test("lists the policies and opens one as a sheet with its document", async ({ page }) => {
    await mockPolicies(page);
    await openNav(page, "Policies");
    const table = page.getByTestId("policies-table");
    await expect(table.getByText("ops-read", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await table.getByText("ops-read", { exact: true }).click();
    await expect(page).toHaveURL(/#\/access\/policies\?sheet=policy-ops-read/);
    const doc = page.getByTestId("policy-document");
    await expect(doc).toHaveValue(/"team_name": "ops"/, { timeout: LOAD_TIMEOUT });
  });

  test("a policy named new opens its own sheet, not the create sheet", async ({ page }) => {
    const named = { ...POLICY, metadata: { ...POLICY.metadata, name: "new" } };
    await page.route("**/v1/tenants/list", (route) => {
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ tenants: [], total: 0 }) });
    });
    await page.route("**/v1/abac/policies**", (route) => {
      const path = new URL(route.request().url()).pathname;
      const body = path === "/v1/abac/policies" ? { policies: [named] } : named;
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
    });
    await openNav(page, "Policies");
    const table = page.getByTestId("policies-table");
    await table.getByText("new", { exact: true }).click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/#\/access\/policies\?sheet=policy-new$/);
    const doc = page.getByTestId("policy-document");
    await expect(doc).toHaveValue(/"name": "new"/, { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("policy-delete")).toBeVisible();

    await page.reload();
    await expect(page.getByTestId("policy-document")).toHaveValue(/"name": "new"/, { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("policy-delete")).toBeVisible();

    await page.goto("/#/access/policies");
    await page.getByTestId("policies-create").click({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/sheet=new$/);
    await expect(page.getByTestId("policy-document")).toHaveValue(/"apiVersion"/, { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("policy-delete")).toHaveCount(0);
  });

  test("creates a policy from its document, keys unchanged", async ({ page }) => {
    const seen = await mockPolicies(page);
    await openNav(page, "Policies");
    await expect(page.getByTestId("policies-table").getByText("ops-read", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("policies-create").click();
    await expect(page).toHaveURL(/sheet=new/);
    const doc = page.getByTestId("policy-document");
    await expect(doc).toHaveValue(/"apiVersion"/, { timeout: LOAD_TIMEOUT });

    await doc.fill("{ not json");
    await page.getByTestId("policy-save").click();
    await expect(page.getByText(/not valid JSON/)).toBeVisible();

    await doc.fill(JSON.stringify(POLICY));
    await page.getByTestId("policy-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "POST").length).toBe(1);
    const sent = JSON.parse(seen.find((s) => s.method === "POST")!.body) as Record<string, unknown>;
    expect(sent).toEqual(POLICY);
    await expect(page.getByTestId("policy-sheet")).toHaveCount(0);
  });

  test("saves an edited document with a PUT and refuses a rename", async ({ page }) => {
    const seen = await mockPolicies(page);
    await page.goto("/#/access/policies?sheet=policy-ops-read");
    const doc = page.getByTestId("policy-document");
    await expect(doc).toHaveValue(/ops-read/, { timeout: LOAD_TIMEOUT });

    const renamed = { ...POLICY, metadata: { ...POLICY.metadata, name: "other" } };
    await doc.fill(JSON.stringify(renamed));
    await page.getByTestId("policy-save").click();
    await expect(page.getByText(/cannot be renamed/)).toBeVisible();

    const edited = { ...POLICY, metadata: { ...POLICY.metadata, priority: 20 } };
    await doc.fill(JSON.stringify(edited));
    await page.getByTestId("policy-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "PUT").length).toBe(1);
    const put = seen.find((s) => s.method === "PUT")!;
    expect(put.path).toBe("/v1/abac/policies/ops-read");
    expect(JSON.parse(put.body)).toEqual(edited);
  });

  test("delete asks first, then deletes the named policy", async ({ page }) => {
    const seen = await mockPolicies(page);
    await page.goto("/#/access/policies?sheet=policy-ops-read");
    await expect(page.getByTestId("policy-document")).toHaveValue(/ops-read/, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("policy-delete").click();
    const dialog = page.getByTestId("policy-delete-confirm");
    await expect(dialog).toBeVisible();
    expect(seen.filter((s) => s.method === "DELETE")).toHaveLength(0);
    await dialog.getByRole("button", { name: "Delete policy" }).click();
    await expect.poll(() => seen.filter((s) => s.method === "DELETE").map((s) => s.path)).toEqual(["/v1/abac/policies/ops-read"]);
  });
});

test.describe("Web mode - permissions inspector", () => {
  test("checks another identity and shows the decision and reason", async ({ page }) => {
    const bodies: string[] = [];
    await page.route("**/permissions/authorize", (route) => {
      const body = route.request().postData() ?? "";
      // The connect-time Permissions nav probe checks the caller's own
      // permissions/authorize; the shared fixture answers it.
      const probe = JSON.parse(body || "{}") as { resource?: string; action?: string };
      if (probe.resource === "permissions" && probe.action === "authorize") {
        void route.fallback();
        return;
      }
      bodies.push(body);
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ allowed: false, reason: "no rule allows kv:write" }),
      });
    });
    await openNav(page, "Permissions");
    await page.getByTestId("permissions-check").click();
    await expect(page.getByText("Enter a resource, such as kv/ops/config.")).toBeVisible();
    expect(bodies).toHaveLength(0);

    await page.getByTestId("permissions-resource").fill("kv/ops/a");
    await page.getByTestId("permissions-action").fill("kv:write");
    await page.getByTestId("permissions-subject").fill("bob");
    await page.getByTestId("permissions-tenant").fill("acme");
    await page.getByTestId("permissions-roles").fill("reader, auditor");
    await page.getByTestId("permissions-check").click();

    const decision = page.getByTestId("permissions-decision");
    await expect(decision).toContainText("Denied", { timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("permissions-reason")).toHaveText("no rule allows kv:write");
    expect(JSON.parse(bodies[0])).toEqual({
      resource: "kv/ops/a",
      action: "kv:write",
      identity: { subject: "bob", tenant_id: "acme", roles: ["reader", "auditor"] },
    });
  });

  test("a named subject needs its tenant: none sends no request, one sends identity.tenant_id", async ({ page }) => {
    const bodies: string[] = [];
    await page.route("**/permissions/authorize", (route) => {
      const body = route.request().postData() ?? "";
      const probe = JSON.parse(body || "{}") as { resource?: string; action?: string };
      if (probe.resource === "permissions" && probe.action === "authorize") {
        void route.fallback();
        return;
      }
      bodies.push(body);
      void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ allowed: true }) });
    });
    await openNav(page, "Permissions");
    await page.getByTestId("permissions-resource").fill("kv/ops/a");
    await page.getByTestId("permissions-action").fill("kv:read");
    await page.getByTestId("permissions-subject").fill("carol");
    await page.getByTestId("permissions-check").click();
    await expect(page.getByText("Enter the subject's tenant.")).toBeVisible();
    await expect(page.getByTestId("permissions-decision")).toHaveCount(0);
    expect(bodies).toHaveLength(0);

    await page.getByTestId("permissions-tenant").fill("globex");
    await expect(page.getByText("Enter the subject's tenant.")).toHaveCount(0);
    await page.getByTestId("permissions-check").click();
    await expect(page.getByTestId("permissions-decision")).toContainText("Allowed", { timeout: LOAD_TIMEOUT });
    expect(bodies).toHaveLength(1);
    expect(JSON.parse(bodies[0])).toEqual({
      resource: "kv/ops/a",
      action: "kv:read",
      identity: { subject: "carol", tenant_id: "globex" },
    });
  });
});
