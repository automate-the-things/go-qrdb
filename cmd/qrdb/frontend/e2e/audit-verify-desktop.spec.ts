// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * audit-verify-desktop.spec.ts (mocked tier, desktop/Wails transport)
 *
 * The Audit page's "Verify audit chain" and "Verify replicated chain"
 * buttons on the desktop (#1889): client.audit.verifyChain ->
 * AuditBinding.VerifyChain and client.audit.verifyReplicatedChain ->
 * AuditBinding.VerifyReplicatedChain, plus the failure path. The web/REST
 * path is audit-verify-web.spec.ts.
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

async function openAudit(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Audit Log", { exact: true }).click();
  await expect(page.getByRole("heading", { name: "Audit log", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Audit page chain verify (desktop/Wails transport)", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("reports a verified audit chain and a verified replicated chain", async ({ page }) => {
    await openAudit(page);

    await page.getByTestId("audit-verify-chain").click();
    await expect(page.getByTestId("audit-chain-result")).toHaveText(
      "The audit chain verified: 42 record(s) in 2 file(s), back to its origin.",
    );

    await page.getByTestId("audit-verify-replicated").click();
    await expect(page.getByTestId("audit-replicated-result")).toHaveText(
      "The replicated chain verified: 17 event(s), sequence 14 to 30, from a pruned tail.",
    );
  });

  test("a failed replicated verify shows an error toast and no result", async ({ page }) => {
    await openAudit(page);
    await injectError(page, "AuditBinding.VerifyReplicatedChain", "replicated chain unavailable");

    await page.getByTestId("audit-verify-replicated").click();
    await expect(page.getByText(/The node did not verify the replicated chain/)).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("audit-replicated-result")).toHaveCount(0);

    await clearError(page, "AuditBinding.VerifyReplicatedChain");
  });
});
