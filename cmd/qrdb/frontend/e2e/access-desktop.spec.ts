// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The desktop app manages ABAC policies and auth factors over its bindings
 * (PolicyBinding, UserFactorBinding), and the signed-in tenant's delegation
 * policies over CertBinding, with the same pages as the web client.
 */

import type { Page } from "@playwright/test";
import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";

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

async function openNav(page: Page, label: string): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText(label, { exact: true }).click();
}

test.describe("Admin - policies (desktop)", () => {
  test.use({ mockState: { ...secondLaunchEmbeddedState, abacPolicies: [POLICY] } });

  test("lists the policies and creates one", async ({ page }) => {
    await openNav(page, "Policies");
    const table = page.getByTestId("policies-table");
    await expect(table.getByText("ops-read", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.getByTestId("policies-create").click();
    const doc = page.getByTestId("policy-document");
    await expect(doc).toHaveValue(/"apiVersion"/, { timeout: LOAD_TIMEOUT });
    const created = { ...POLICY, metadata: { ...POLICY.metadata, name: "ops-write" } };
    await doc.fill(JSON.stringify(created));
    await page.getByTestId("policy-save").click();
    await expect(page.getByTestId("policy-sheet")).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    await expect(table.getByText("ops-write", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
  });
});

test.describe("Admin - auth factors (desktop)", () => {
  test.use({
    mockState: {
      ...secondLaunchEmbeddedState,
      users: [
        {
          id: "42",
          username: "alice",
          tenant: "default",
          tenantId: "default",
          lifecycle: "active",
          createdAt: "2026-11-01T00:00:00Z",
          updatedAt: "2026-11-01T00:00:00Z",
        },
        {
          id: "43",
          username: "bob",
          tenant: "default",
          tenantId: "default",
          lifecycle: "active",
          createdAt: "2026-11-01T00:00:00Z",
          updatedAt: "2026-11-01T00:00:00Z",
        },
      ],
      userFactors: [
        {
          id: "f-1",
          user_id: "42",
          type: "x509",
          label: "Work key",
          credential: "AAEC",
          registered_at: "2026-11-02T00:00:00Z",
        },
      ],
    },
  });

  test("lists a user's factors", async ({ page }) => {
    await openNav(page, "Auth factors");
    await expect(page.getByTestId("factors-pick")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "alice" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-user").selectOption("42");
    const table = page.getByTestId("factors-table");
    await expect(table.getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("x509", { exact: true })).toBeVisible();
    await expect(page.getByTestId("factors-add")).toBeEnabled();
  });

  test("switching the picked user closes an open Add factor sheet", async ({ page }) => {
    await openNav(page, "Auth factors");
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "bob" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-user").selectOption("42");
    await expect(page.getByTestId("factors-table").getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-add").click();
    await expect(page.getByTestId("factor-sheet")).toBeVisible();
    await page.getByTestId("factor-type").selectOption("piv");
    await page.getByTestId("factor-label").fill("Alice badge");
    await page.getByTestId("factor-credential").fill("BAUG");

    await page.getByTestId("factors-user").selectOption("43");
    await expect(page.getByTestId("factor-sheet")).toHaveCount(0);
    // Nothing was enrolled for bob: his list is still empty.
    await expect(page.getByTestId("factors-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.getByTestId("factors-add").click();
    await expect(page.getByTestId("factor-label")).toHaveValue("");
    await expect(page.getByTestId("factor-credential")).toHaveValue("");
  });
});

test.describe("Admin - delegation policies (desktop)", () => {
  test.use({ mockState: { ...secondLaunchEmbeddedState, delegationPolicies: [] } });

  test("creates the first policy from an empty list, then deletes it", async ({ page }) => {
    await openNav(page, "Tenants");
    await expect(page.getByTestId("delegation-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("delegation-principal").fill("svc-xkms");
    await page.getByTestId("delegation-scope").fill("users:read");
    await page.getByTestId("delegation-save").click();
    const table = page.getByTestId("delegation-table");
    await expect(table.getByText("svc-xkms")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("users:read")).toBeVisible();

    await page.getByRole("button", { name: "Delete the policy for svc-xkms" }).click();
    await page.getByTestId("delegation-delete-confirm").getByRole("button", { name: "Delete policy" }).click();
    await expect(page.getByTestId("delegation-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });
});

test.describe("Admin - permissions inspector (desktop)", () => {
  test.use({ mockState: { ...secondLaunchEmbeddedState } });

  test("a named subject needs its tenant: none sends no request, one sends identity.tenantID", async ({ page }) => {
    const sent = (): Promise<Record<string, unknown>[]> =>
      page.evaluate(
        () =>
          ((window as unknown as { __QRDB_MOCK_STATE__: { authorizeRequests?: Record<string, unknown>[] } }).__QRDB_MOCK_STATE__
            .authorizeRequests ?? []) as Record<string, unknown>[],
      );
    await openNav(page, "Permissions");
    await page.getByTestId("permissions-resource").fill("kv/ops/a", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("permissions-action").fill("kv:read");
    await page.getByTestId("permissions-subject").fill("carol");
    await page.getByTestId("permissions-check").click();
    await expect(page.getByText("Enter the subject's tenant.")).toBeVisible();
    expect(await sent()).toHaveLength(0);

    await page.getByTestId("permissions-tenant").fill("globex");
    await page.getByTestId("permissions-check").click();
    await expect(page.getByTestId("permissions-decision")).toContainText("Allowed", { timeout: LOAD_TIMEOUT });
    expect(await sent()).toEqual([
      { resource: "kv/ops/a", action: "kv:read", identity: { subject: "carol", tenantID: "globex", roles: [] } },
    ]);
  });
});
