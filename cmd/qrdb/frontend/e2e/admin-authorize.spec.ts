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
 * Access > Authorize inspector: reached from the Access rail group and from
 * #/access/authorize, driven over the RoleBinding.Authorize mock in
 * fixtures/wails-mock.ts (an identity holding "admin" is allowed, any other
 * is denied with a reason, no identity is refused as the Go client does).
 */

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

/** Waits for the app shell to load. */
async function waitForShell(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Opens Access > Authorize from the rail. */
async function openAuthorize(page: Page): Promise<void> {
  await waitForShell(page);
  await page.locator("aside").getByText("Authorize", { exact: true }).click();
  await expect(page.locator(".breadcrumbs").getByText("Authorize", { exact: true })).toBeVisible();
}

/** Fills the question form and submits it. */
async function ask(
  page: Page,
  q: { subject?: string; tenant?: string; roles?: string; resource: string; action: string },
): Promise<void> {
  await page.getByTestId("authorize-subject").fill(q.subject ?? "");
  await page.getByTestId("authorize-tenant").fill(q.tenant ?? "");
  await page.getByTestId("authorize-roles").fill(q.roles ?? "");
  await page.getByTestId("authorize-resource").fill(q.resource);
  await page.getByTestId("authorize-action").fill(q.action);
  await page.getByTestId("authorize-submit").click();
}

test.describe("Admin Authorize inspector", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("is reachable from the Access rail group and updates the hash", async ({ page }) => {
    await openAuthorize(page);
    await expect(page).toHaveURL(/#\/access\/authorize$/);
    await expect(page.getByRole("heading", { name: "Authorize" })).toBeVisible();
    await expect(page.getByTestId("authorize-form")).toBeVisible();
  });

  test("is reachable directly at #/access/authorize", async ({ page }) => {
    await page.goto("/#/access/authorize");
    await expect(page.getByTestId("authorize-form")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(
      page.locator(".breadcrumbs").getByText("Authorize", { exact: true }),
    ).toBeVisible();
  });

  test("shows Allowed for an identity the server allows, with the question echoed", async ({
    page,
  }) => {
    await openAuthorize(page);
    await ask(page, {
      subject: "alice",
      tenant: "acme",
      roles: "admin, reader",
      resource: "kv",
      action: "put",
    });

    const result = page.getByTestId("authorize-result");
    await expect(result.getByText("Allowed", { exact: true })).toBeVisible();
    await expect(page.getByTestId("authorize-reason")).toHaveCount(0);
    await expect(page.getByTestId("authorize-error")).toHaveCount(0);
    const asked = page.getByTestId("authorize-asked");
    await expect(asked).toContainText("alice in tenant acme");
    await expect(asked).toContainText("admin, reader");
    await expect(asked).toContainText("kv");
    await expect(asked).toContainText("put");
  });

  test("sends the identity, roles, resource and action to RoleBinding.Authorize", async ({
    page,
  }) => {
    await openAuthorize(page);
    await page.evaluate(() => {
      const w = window as unknown as {
        go: { main: { RoleBinding: Record<string, (...a: unknown[]) => Promise<unknown>> } };
        __authorizeCalls?: unknown[];
      };
      const rb = w.go.main.RoleBinding;
      const orig = rb.Authorize;
      w.__authorizeCalls = [];
      rb.Authorize = (...a: unknown[]) => {
        w.__authorizeCalls!.push(a[0]);
        return orig(...a);
      };
    });
    await ask(page, {
      subject: "bob",
      tenant: "acme",
      roles: " reader ,writer,",
      resource: "kv",
      action: "get",
    });
    await expect(page.getByTestId("authorize-result")).toBeVisible();

    const calls = await page.evaluate(
      () => (window as unknown as { __authorizeCalls: unknown[] }).__authorizeCalls,
    );
    expect(calls).toEqual([
      {
        identity: { subject: "bob", tenant_id: "acme", roles: ["reader", "writer"] },
        resource: "kv",
        action: "get",
      },
    ]);
  });

  test("shows Denied with the server's reason verbatim", async ({ page }) => {
    await openAuthorize(page);
    await ask(page, {
      subject: "bob",
      tenant: "acme",
      roles: "reader",
      resource: "kv",
      action: "put",
    });

    const result = page.getByTestId("authorize-result");
    await expect(result.getByText("Denied", { exact: true })).toBeVisible();
    await expect(page.getByTestId("authorize-reason")).toHaveText(
      "unauthorized: bob has no grant for kv:put",
    );
    await expect(page.getByTestId("authorize-error")).toHaveCount(0);
  });

  test("shows a refused question as an error, distinct from a denial", async ({ page }) => {
    await openAuthorize(page);
    await injectError(
      page,
      "RoleBinding.Authorize",
      "403 Forbidden: permissions:resolve required in tenant acme",
    );
    await ask(page, { subject: "bob", tenant: "acme", resource: "kv", action: "get" });

    const result = page.getByTestId("authorize-result");
    await expect(result.getByText("Question refused", { exact: true })).toBeVisible();
    await expect(page.getByTestId("authorize-error")).toContainText(
      "permissions:resolve required in tenant acme",
    );
    await expect(result.getByText("Denied", { exact: true })).toHaveCount(0);
    await expect(result.getByText("Allowed", { exact: true })).toHaveCount(0);

    await clearError(page, "RoleBinding.Authorize");
    await ask(page, {
      subject: "bob",
      tenant: "acme",
      roles: "admin",
      resource: "kv",
      action: "get",
    });
    await expect(result.getByText("Allowed", { exact: true })).toBeVisible();
    await expect(page.getByTestId("authorize-error")).toHaveCount(0);
  });

  test("asking about yourself on desktop shows the client's refusal", async ({ page }) => {
    await openAuthorize(page);
    await ask(page, { resource: "kv", action: "get" });

    await expect(page.getByTestId("authorize-error")).toContainText("invalid identity");
    await expect(page.getByTestId("authorize-asked")).toContainText("You (the signed-in identity)");
  });

  test("requires a resource, an action, and both subject and tenant or neither", async ({
    page,
  }) => {
    await openAuthorize(page);
    await page.getByTestId("authorize-subject").fill("bob");
    await page.getByTestId("authorize-submit").click();

    const form = page.getByTestId("authorize-form");
    await expect(form.getByText("Enter a resource, for example kv.")).toBeVisible();
    await expect(form.getByText("Enter an action, for example get.")).toBeVisible();
    await expect(form.getByText(/Enter the tenant of this subject/)).toBeVisible();
    await expect(page.getByTestId("authorize-result")).toHaveCount(0);
  });
});
