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
 * E2E tests for the invitation operations: invitations.invite from the user
 * manager (InviteUserModal) and invitations.redeem from the connection
 * manager (RedeemInvitationModal), against the mocked InvitationBinding.
 */

import {
  test,
  expect,
  defaultMockState,
  secondLaunchEmbeddedState,
  injectError,
} from "./fixtures/wails-mock.ts";
import { waitForConnectionManager } from "./fixtures/embedded-wizard-steps.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const CSR_PEM = "-----BEGIN CERTIFICATE REQUEST-----\nMOCKCSR\n-----END CERTIFICATE REQUEST-----";

/** Navigates to admin mode and opens the Users view. */
async function navigateToUsers(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.locator("aside").getByText("Users").click();
  await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible();
}

/** Issues an invitation through the mock binding and returns its token. */
async function issueInvitation(page: Page, username: string): Promise<string> {
  return page.evaluate((u: string) => {
    const w = window as unknown as {
      go: {
        main: {
          InvitationBinding: {
            Invite: (req: { username: string }) => Promise<{ token: string }>;
          };
        };
      };
    };
    return w.go.main.InvitationBinding.Invite({ username: u }).then((r) => r.token);
  }, username);
}

/** Opens the redeem modal from the empty connection manager and fills it. */
async function openAndFillRedeem(page: Page, token: string): Promise<void> {
  await page.getByRole("button", { name: "Redeem Invitation" }).click();
  await expect(page.getByRole("heading", { name: "Redeem Invitation" })).toBeVisible();
  // The desktop dials the server given here, so it asks for it.
  await expect(page.getByTestId("redeem-browser-note")).toHaveCount(0);
  await page.locator("#redeem-server").fill("qrdb.example.com:8443");
  await page.locator("#redeem-transport").selectOption("grpc");
  await page.locator("#redeem-ca-file").fill("/tmp/ca.pem");
  await page.locator("#redeem-tenant").fill("default");
  await page.locator("#redeem-token").fill(token);
  await page.locator("#redeem-csr").fill(CSR_PEM);
}

test.describe("Admin - Invitations", () => {
  test.describe("Invite", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("invite from the user manager shows the one-time token", async ({ page }) => {
      await navigateToUsers(page);
      await page.getByRole("button", { name: "Invite User" }).click();
      await page.locator("#invite-username").fill("carol");
      await page.locator("#invite-email").fill("carol@acme.com");
      await page.getByRole("button", { name: "Invite", exact: true }).click();

      await expect(page.getByRole("heading", { name: "Invitation created" })).toBeVisible();
      // Svelte sets the value as a property, not an attribute.
      const tokenInput = page.locator("input[readonly].font-mono");
      await expect(tokenInput).toHaveValue(/inv-token-\d+-carol/);
    });

    test("invite error shows a toast and keeps the form", async ({ page }) => {
      await navigateToUsers(page);
      await injectError(page, "InvitationBinding.Invite", "username already exists");
      await page.getByRole("button", { name: "Invite User" }).click();
      await page.locator("#invite-username").fill("dave");
      await page.getByRole("button", { name: "Invite", exact: true }).click();

      await expect(page.locator('[role="alert"]').last()).toContainText("username already exists");
      await expect(page.locator("#invite-username")).toBeVisible();
    });
  });

  test.describe("Redeem", () => {
    test.use({ mockState: defaultMockState });

    test("redeem with an issued token returns the certificate", async ({ page }) => {
      await page.goto("/");
      await waitForConnectionManager(page);
      const token = await issueInvitation(page, "erin");

      await openAndFillRedeem(page, token);
      await page.getByRole("button", { name: "Redeem", exact: true }).click();

      await expect(page.getByRole("heading", { name: "Invitation redeemed" })).toBeVisible();
      await expect(page.getByTestId("redeem-username")).toHaveText("erin");
      await expect(page.getByTestId("redeem-user-id")).toHaveText(/user-inv-\d+/);
      await expect(page.getByTestId("redeem-cert-pem")).toHaveValue(
        /BEGIN CERTIFICATE[\s\S]*MOCK-erin/,
      );
      await expect(page.getByRole("button", { name: "Copy certificate" })).toBeVisible();
    });

    test("redeem of an unknown token shows the error in the modal", async ({ page }) => {
      await page.goto("/");
      await waitForConnectionManager(page);

      await openAndFillRedeem(page, "not-an-issued-token");
      await page.getByRole("button", { name: "Redeem", exact: true }).click();

      await expect(page.getByTestId("redeem-error")).toContainText(
        "invitation token is invalid or expired",
      );
      await expect(page.getByTestId("redeem-result")).toHaveCount(0);
    });

    test("a redeemed token cannot be redeemed twice", async ({ page }) => {
      await page.goto("/");
      await waitForConnectionManager(page);
      const token = await issueInvitation(page, "frank");

      await openAndFillRedeem(page, token);
      await page.getByRole("button", { name: "Redeem", exact: true }).click();
      await expect(page.getByTestId("redeem-username")).toHaveText("frank");
      await page.getByRole("button", { name: "Done" }).click();

      await openAndFillRedeem(page, token);
      await page.getByRole("button", { name: "Redeem", exact: true }).click();
      await expect(page.getByTestId("redeem-error")).toContainText(
        "invitation token is invalid or expired",
      );
    });

    test("redeem binding error shows in the modal", async ({ page }) => {
      await page.goto("/");
      await waitForConnectionManager(page);
      const token = await issueInvitation(page, "grace");
      await injectError(page, "InvitationBinding.Redeem", "connection refused");

      await openAndFillRedeem(page, token);
      await page.getByRole("button", { name: "Redeem", exact: true }).click();

      await expect(page.getByTestId("redeem-error")).toContainText("connection refused");
    });

    test("redeem requires a CSR PEM", async ({ page }) => {
      await page.goto("/");
      await waitForConnectionManager(page);

      await openAndFillRedeem(page, "any-token");
      await page.locator("#redeem-csr").fill("");
      await page.getByRole("button", { name: "Redeem", exact: true }).click();

      await expect(page.getByTestId("redeem-error")).toContainText("CSR PEM is required.");
    });
  });

  // Access > Invitations (#/access/invitations): the outstanding invitations
  // (pending accounts with no cert binding) and their reissue.
  test.describe("Invitations page", () => {
    test.use({ mockState: secondLaunchEmbeddedState });

    test("lists only pending unbound accounts; reissue supersedes the old token", async ({
      page,
    }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      const doraToken = await issueInvitation(page, "dora");
      const fayToken = await issueInvitation(page, "fay");
      // erin redeemed: active and bound, so no longer an invitation.
      expect(await redeemDirect(page, await issueInvitation(page, "erin"))).toBe("ok");
      await createUser(page, "ivan", "active");

      await page.locator("aside").getByText("Invitations").click();
      const table = page.getByTestId("invitations-table");
      await expect(table.getByText("dora")).toBeVisible({ timeout: LOAD_TIMEOUT });
      await expect(table.getByText("fay")).toBeVisible();
      await expect(table.getByText("erin")).toHaveCount(0);
      await expect(table.getByText("ivan")).toHaveCount(0);

      // Cancel changes nothing: fay's original token still redeems.
      await page.getByRole("button", { name: "Reissue invitation for fay" }).click();
      await expect(page.getByTestId("invitation-reissue-sheet")).toBeVisible();
      await page.getByTestId("invitation-reissue").click();
      await expect(page.getByTestId("invitation-reissue-confirm")).toContainText("stops working");
      await page.getByTestId("invitation-reissue-confirm-cancel").click();
      await expect(page.getByTestId("invitation-reissued")).toHaveCount(0);
      expect(await redeemDirect(page, fayToken)).toBe("ok");
      await page.keyboard.press("Escape");
      await expect(page.getByTestId("invitation-reissue-sheet")).toBeHidden();

      await page.getByRole("button", { name: "Reissue invitation for dora" }).click();
      await expect(page).toHaveURL(/sheet=reissue-/);
      await page.getByTestId("invitation-reissue").click();
      await page.getByTestId("invitation-reissue-confirm-confirm").click();
      const token = page.getByTestId("invitation-reissued-token");
      await expect(token).toHaveText(/inv-token-\d+-dora/);
      await expect(page.getByTestId("invitation-reissued-expires")).not.toBeEmpty();
      await expect(page.getByTestId("invitation-reissue-warning")).toHaveCount(0);
      const newToken = (await token.textContent()) ?? "";
      expect(newToken).not.toBe(doraToken);

      // The earlier token no longer redeems; the reissued one does.
      expect(await redeemDirect(page, doraToken)).toContain("invalid or expired");
      expect(await redeemDirect(page, newToken)).toBe("ok");
      await page.getByTestId("invitation-reissued-done").click();
      await page.getByTestId("invitations-refresh").click();
      await expect(page.getByTestId("invitations-empty")).toBeVisible();
    });

    test("an account that is no longer pending is refused in plain text", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      const token = await issueInvitation(page, "gus");
      await page.locator("aside").getByText("Invitations").click();
      await page.getByRole("button", { name: "Reissue invitation for gus" }).click();
      // gus redeems while the sheet is open.
      expect(await redeemDirect(page, token)).toBe("ok");
      await page.getByTestId("invitation-reissue").click();
      await page.getByTestId("invitation-reissue-confirm-confirm").click();
      await expect(page.getByTestId("invitation-reissue-error")).toContainText(
        "gus is no longer pending",
      );
      await expect(page.getByTestId("invitation-reissued")).toHaveCount(0);
    });

    test("the deep link opens the reissue sheet", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await issueInvitation(page, "hana");
      const id = await page.evaluate(async () => {
        const w = window as unknown as {
          go: {
            main: {
              UserBinding: { List: () => Promise<{ users: { id: string; username: string }[] }> };
            };
          };
        };
        const r = await w.go.main.UserBinding.List();
        return r.users.find((u) => u.username === "hana")?.id ?? "";
      });
      expect(id).not.toBe("");
      await page.evaluate((h: string) => {
        window.location.hash = h;
      }, `/access/invitations?sheet=reissue-${id}`);
      await expect(page.getByTestId("invitation-reissue-sheet")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await expect(page.getByTestId("invitation-reissue-detail")).toContainText("hana");
    });

    test("the empty state links to Users", async ({ page }) => {
      await page.goto("/");
      await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({
        timeout: LOAD_TIMEOUT,
      });
      await page.locator("aside").getByText("Invitations").click();
      await expect(page.getByTestId("invitations-empty")).toContainText(
        "No invitation is outstanding",
      );
      await page
        .getByTestId("invitations-empty")
        .getByRole("button", { name: "Invite user" })
        .click();
      await expect(page.locator(".breadcrumbs").getByText("Users")).toBeVisible();
    });
  });
});

/** Redeems token through the mocked binding: "ok", or the refusal's message. */
async function redeemDirect(page: Page, token: string): Promise<string> {
  return page.evaluate(
    async ({ t, csr }: { t: string; csr: string }) => {
      const w = window as unknown as {
        go: {
          main: {
            InvitationBinding: { Redeem: (req: Record<string, string>) => Promise<unknown> };
          };
        };
      };
      try {
        await w.go.main.InvitationBinding.Redeem({ tenantID: "default", token: t, csrPEM: csr });
        return "ok";
      } catch (err: unknown) {
        return err instanceof Error ? err.message : String(err);
      }
    },
    { t: token, csr: CSR_PEM },
  );
}

/** Creates an account through the mocked UserBinding. */
async function createUser(page: Page, username: string, lifecycle: string): Promise<void> {
  await page.evaluate(
    async ({ u, l }: { u: string; l: string }) => {
      const w = window as unknown as {
        go: {
          main: { UserBinding: { Create: (req: Record<string, string>) => Promise<unknown> } };
        };
      };
      await w.go.main.UserBinding.Create({ username: u, lifecycle: l });
    },
    { u: username, l: lifecycle },
  );
}
