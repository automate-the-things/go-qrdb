// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * Access > Policies: the ABAC policies page, driven end to end over the
 * ABACPolicyBinding mock in fixtures/wails-mock.ts. It lists, creates,
 * disables and enables, and deletes (after confirmation) a policy, and shows
 * the named error when a call fails.
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
  holdCall,
  releaseCall,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

interface PolicyWire {
  apiVersion: string;
  kind: string;
  metadata: { name: string; tenant?: string; description?: string; priority?: number; updated?: string };
  spec: {
    enabled?: boolean;
    subjects: { roles?: string[]; users?: string[]; groups?: string[] };
    rules: { name: string; effect: string; actions: string[]; resources: string[] }[];
  };
}

async function navigateToPolicies(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Policies", { exact: true }).click();
  await expect(page.getByTestId("policies-page")).toBeVisible();
}

function abac(page: Page) {
  return {
    create: (p: PolicyWire) =>
      page.evaluate((policy: PolicyWire) => {
        const go = (window as unknown as { go: { main: { ABACPolicyBinding: { Create: (p: PolicyWire) => Promise<unknown> } } } }).go;
        return go.main.ABACPolicyBinding.Create(policy);
      }, p),
    get: (name: string) =>
      page.evaluate((n: string) => {
        const go = (window as unknown as { go: { main: { ABACPolicyBinding: { Get: (t: string, n: string) => Promise<PolicyWire> } } } }).go;
        return go.main.ABACPolicyBinding.Get("", n).catch(() => null);
      }, name),
    update: (p: PolicyWire) =>
      page.evaluate((policy: PolicyWire) => {
        const go = (window as unknown as { go: { main: { ABACPolicyBinding: { Update: (p: PolicyWire) => Promise<PolicyWire> } } } }).go;
        return go.main.ABACPolicyBinding.Update(policy);
      }, p),
  };
}

type Binding = Record<string, (...args: unknown[]) => Promise<{ id: string }>>;

/** Creates an entity through a mock binding and returns its generated ID. */
async function createVia(page: Page, binding: string, req: Record<string, string>): Promise<string> {
  return page.evaluate(
    async ({ b, r }: { b: string; r: Record<string, string> }) => {
      const go = (window as unknown as { go: { main: Record<string, Binding> } }).go;
      return (await go.main[b]!.Create!(r)).id;
    },
    { b: binding, r: req },
  );
}

const createRole = (page: Page, name: string) => createVia(page, "RoleBinding", { name });
const createUser = (page: Page, username: string) => createVia(page, "UserBinding", { username });
const createGroup = (page: Page, name: string) => createVia(page, "GroupBinding", { name });

/** Opens another sheet in the same document, as a click in the list does. */
async function selectSheet(page: Page, sheet: string): Promise<void> {
  await page.evaluate((s: string) => {
    window.location.hash = `#/access/policies?sheet=${s}`;
  }, sheet);
}

const OTHER: PolicyWire = {
  apiVersion: "abac.qrdb.io/v1",
  kind: "Policy",
  metadata: { name: "write-logs" },
  spec: {
    subjects: { roles: ["writer"] },
    rules: [{ name: "write-all", effect: "allow", actions: ["write"], resources: ["/logs/**"] }],
  },
};

const SEED: PolicyWire = {
  apiVersion: "abac.qrdb.io/v1",
  kind: "Policy",
  metadata: { name: "audit-read", description: "auditors read logs", priority: 5 },
  spec: {
    subjects: { roles: ["auditor"] },
    rules: [{ name: "read-logs", effect: "allow", actions: ["read"], resources: ["/logs/**"] }],
  },
};

test.describe("Access - Policies", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("is reachable from Access and says what to do first when empty", async ({ page }) => {
    await navigateToPolicies(page);
    await expect(page.getByText("No policies yet.", { exact: false })).toBeVisible();
    await expect(page.getByTestId("policies-create")).toBeVisible();
  });

  test("lists a seeded policy and opens its detail sheet", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await page.getByTestId("policies-refresh").click();

    const table = page.getByTestId("policies-table");
    await expect(table.getByText("audit-read")).toBeVisible();
    await expect(table.getByText("Enabled", { exact: true })).toBeVisible();

    await table.getByText("audit-read").click();
    const sheet = page.getByTestId("policy-detail-sheet");
    await expect(sheet.getByText("Policy audit-read")).toBeVisible();
    await expect(sheet.getByTestId("policy-rule")).toContainText("read-logs");
    await expect(sheet.getByTestId("policy-rule")).toContainText("/logs/**");
    await expect(sheet.getByText("auditor", { exact: true })).toBeVisible();
  });

  test("creates a deny policy that travels verbatim to the binding", async ({ page }) => {
    await navigateToPolicies(page);
    // The evaluator matches subject IDs, never names: the form takes names
    // and the stored policy carries the IDs they resolve to.
    const auditorId = await createRole(page, "auditor");
    const viewerId = await createRole(page, "viewer");
    const userId = await createUser(page, "policy-subject");
    const groupId = await createGroup(page, "ops");
    await page.getByTestId("policies-create").click();
    const sheet = page.getByTestId("policy-create-sheet");
    await expect(sheet).toBeVisible();

    // Submitting empty names every missing field.
    await page.getByTestId("policy-create-submit").click();
    await expect(sheet.getByText("Enter a name for the policy")).toBeVisible();
    await expect(sheet.getByText("Enter at least one action")).toBeVisible();
    await expect(sheet.getByText("Enter at least one resource pattern")).toBeVisible();

    await page.getByTestId("policy-name").fill("deny-secrets");
    await page.getByTestId("policy-description").fill("auditors never read secrets");
    await page.getByTestId("policy-priority").fill("10");
    await page.getByTestId("policy-roles").fill("auditor, viewer");
    await page.getByTestId("policy-users").fill("policy-subject");
    await page.getByTestId("policy-groups").fill("ops");
    await page.getByTestId("policy-effect").selectOption("deny");
    await page.getByTestId("policy-actions").fill("read");
    await page.getByTestId("policy-resources").fill("/secrets/**");
    await page.getByTestId("policy-create-submit").click();

    await expect(page.getByText("Policy deny-secrets created")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("policies-table").getByText("deny-secrets")).toBeVisible();

    const stored = await abac(page).get("deny-secrets");
    expect(stored).not.toBeNull();
    expect(stored!.apiVersion).toBe("abac.qrdb.io/v1");
    expect(stored!.metadata.description).toBe("auditors never read secrets");
    expect(stored!.metadata.priority).toBe(10);
    expect(stored!.spec.enabled).toBeUndefined();
    expect(stored!.spec.subjects).toEqual({ roles: [auditorId, viewerId], users: [userId], groups: [groupId] });
    expect(stored!.spec.rules).toEqual([
      { name: "deny-secrets", effect: "deny", actions: ["read"], resources: ["/secrets/**"] },
    ]);
  });

  test("refuses a subject name that resolves to no role, user or group", async ({ page }) => {
    await navigateToPolicies(page);
    await createRole(page, "auditor");
    await page.getByTestId("policies-create").click();
    const sheet = page.getByTestId("policy-create-sheet");
    await page.getByTestId("policy-name").fill("deny-ghosts");
    await page.getByTestId("policy-roles").fill("auditor, ghost-role");
    await page.getByTestId("policy-users").fill("ghost-user");
    await page.getByTestId("policy-groups").fill("ghost-group");
    await page.getByTestId("policy-actions").fill("read");
    await page.getByTestId("policy-resources").fill("/secrets/**");
    await page.getByTestId("policy-create-submit").click();

    await expect(sheet.getByText("No role named ghost-role.", { exact: false })).toBeVisible({ timeout: 5_000 });
    await expect(sheet.getByText("No user named ghost-user.", { exact: false })).toBeVisible();
    await expect(sheet.getByText("No group named ghost-group.", { exact: false })).toBeVisible();
    expect(await abac(page).get("deny-ghosts")).toBeNull();
  });

  test("a delayed failed update does not replace the policy selected since", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await abac(page).create(OTHER);
    await page.goto("/#/access/policies?sheet=policy-audit-read");
    const sheet = page.getByTestId("policy-detail-sheet");
    await expect(sheet.getByTestId("policy-rule")).toContainText("read-logs", { timeout: LOAD_TIMEOUT });

    await holdCall(page, "ABACPolicyBinding.Update");
    await injectError(page, "ABACPolicyBinding.Update", "store unavailable");
    await sheet.getByRole("switch", { name: "Enabled" }).click();
    await selectSheet(page, "policy-write-logs");
    await expect(sheet.getByText("Policy write-logs")).toBeVisible();
    await expect(sheet.getByTestId("policy-rule")).toContainText("write-all");

    expect(await releaseCall(page, "ABACPolicyBinding.Update")).toBe(1);
    await expect(page.getByText("Policy audit-read was not disabled: store unavailable.")).toBeVisible({ timeout: 5_000 });
    // The panel still shows the selected policy, and its switch acts on it.
    await expect(sheet.getByTestId("policy-rule")).toContainText("write-all");
    await clearError(page, "ABACPolicyBinding.Update");
    await sheet.getByRole("switch", { name: "Enabled" }).click();
    await expect(page.getByText("Policy write-logs disabled")).toBeVisible();
    expect((await abac(page).get("write-logs"))!.spec.enabled).toBe(false);
    expect((await abac(page).get("audit-read"))!.spec.enabled).toBeUndefined();
  });

  test("a delayed successful update does not replace the policy selected since", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await abac(page).create(OTHER);
    await page.goto("/#/access/policies?sheet=policy-audit-read");
    const sheet = page.getByTestId("policy-detail-sheet");
    await expect(sheet.getByTestId("policy-rule")).toContainText("read-logs", { timeout: LOAD_TIMEOUT });

    await holdCall(page, "ABACPolicyBinding.Update");
    await sheet.getByRole("switch", { name: "Enabled" }).click();
    await selectSheet(page, "policy-write-logs");
    await expect(sheet.getByTestId("policy-rule")).toContainText("write-all");

    // Hold the list reload too, so only the update's own assignment could
    // put audit-read back in the panel.
    await holdCall(page, "ABACPolicyBinding.List");
    expect(await releaseCall(page, "ABACPolicyBinding.Update")).toBe(1);
    await expect(page.getByText("Policy audit-read disabled")).toBeVisible({ timeout: 5_000 });
    await expect(sheet.getByTestId("policy-rule")).toContainText("write-all");
    await expect(sheet.getByRole("switch", { name: "Enabled" })).toBeChecked();
    await releaseCall(page, "ABACPolicyBinding.List");
    expect((await abac(page).get("audit-read"))!.spec.enabled).toBe(false);
    expect((await abac(page).get("write-logs"))!.spec.enabled).toBeUndefined();
  });

  test("the switch never puts back rules another administrator changed since the panel opened", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await page.goto("/#/access/policies?sheet=policy-audit-read");
    const sheet = page.getByTestId("policy-detail-sheet");
    await expect(sheet.getByTestId("policy-rule")).toContainText("read-logs", { timeout: LOAD_TIMEOUT });

    // Another administrator edits the rules of the version this panel shows.
    const current = (await abac(page).get("audit-read"))!;
    await abac(page).update({
      ...current,
      spec: { ...current.spec, rules: [{ name: "read-audit", effect: "allow", actions: ["read"], resources: ["/audit/**"] }] },
    });

    await sheet.getByRole("switch", { name: "Enabled" }).click();
    await expect(page.getByText("Policy audit-read was not disabled:", { exact: false })).toBeVisible({ timeout: 5_000 });
    await expect(page.getByText("changed concurrently", { exact: false })).toBeVisible();
    const stored = (await abac(page).get("audit-read"))!;
    expect(stored.spec.rules).toEqual([{ name: "read-audit", effect: "allow", actions: ["read"], resources: ["/audit/**"] }]);
    expect(stored.spec.enabled).toBeUndefined();

    // The panel now shows the stored version, and switching that one takes.
    await expect(sheet.getByTestId("policy-rule")).toContainText("read-audit");
    await expect(sheet.getByRole("switch", { name: "Enabled" })).toBeChecked();
    await sheet.getByRole("switch", { name: "Enabled" }).click();
    await expect(page.getByText("Policy audit-read disabled")).toBeVisible();
    const after = (await abac(page).get("audit-read"))!;
    expect(after.spec.enabled).toBe(false);
    expect(after.spec.rules[0]!.name).toBe("read-audit");
  });

  test("says stored policies are documents the server does not enforce", async ({ page }) => {
    await navigateToPolicies(page);
    await expect(page.getByTestId("policies-activation-note")).toContainText("Stored policies are not enforced.");
    await expect(page.getByTestId("policies-activation-note")).toContainText("policy_dir");
    await abac(page).create(SEED);
    await page.getByTestId("policies-refresh").click();
    await page.getByTestId("policies-table").getByText("audit-read").click();
    await page.getByTestId("policy-delete").click();
    const confirm = page.getByTestId("policy-delete-confirm");
    await expect(confirm.getByText("Deleting it does not change enforcement", { exact: false })).toBeVisible();
    await expect(confirm.getByText("stop applying", { exact: false })).toHaveCount(0);
  });

  test("disables and re-enables a policy from its sheet", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await page.goto("/#/access/policies?sheet=policy-audit-read");
    const sheet = page.getByTestId("policy-detail-sheet");
    await expect(sheet.getByText("Policy audit-read")).toBeVisible({ timeout: LOAD_TIMEOUT });

    const toggle = sheet.getByRole("switch", { name: "Enabled" });
    await expect(toggle).toBeChecked();
    await toggle.click();
    await expect(page.getByText("Policy audit-read disabled")).toBeVisible();
    expect((await abac(page).get("audit-read"))!.spec.enabled).toBe(false);
    await expect(page.getByTestId("policies-table").getByText("Disabled", { exact: true })).toBeVisible();

    await toggle.click();
    await expect(page.getByText("Policy audit-read enabled")).toBeVisible();
    expect((await abac(page).get("audit-read"))!.spec.enabled).toBeUndefined();
  });

  test("deletes a policy only after confirmation", async ({ page }) => {
    await navigateToPolicies(page);
    await abac(page).create(SEED);
    await page.getByTestId("policies-refresh").click();
    await page.getByTestId("policies-table").getByText("audit-read").click();

    await page.getByTestId("policy-delete").click();
    const confirm = page.getByTestId("policy-delete-confirm");
    await expect(confirm.getByText("Delete policy audit-read.", { exact: false })).toBeVisible();
    expect(await abac(page).get("audit-read")).not.toBeNull();

    await confirm.getByRole("button", { name: "Delete policy" }).click();
    await expect(page.getByText("Policy audit-read deleted")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByText("No policies yet.", { exact: false })).toBeVisible();
    expect(await abac(page).get("audit-read")).toBeNull();
  });

  test("names what failed when the server refuses a create", async ({ page }) => {
    await navigateToPolicies(page);
    await injectError(page, "ABACPolicyBinding.Create", "invalid policy: rule effect must be allow or deny");
    await page.getByTestId("policies-create").click();
    await page.getByTestId("policy-name").fill("broken");
    await page.getByTestId("policy-actions").fill("read");
    await page.getByTestId("policy-resources").fill("/x");
    await page.getByTestId("policy-create-submit").click();
    await expect(
      page.getByText("Policy broken was not created: invalid policy: rule effect must be allow or deny."),
    ).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("policy-create-sheet")).toBeVisible();
  });
});
