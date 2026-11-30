// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * audit-verify-web.spec.ts (mocked tier, web/REST transport)
 *
 * The Audit page's "Verify audit chain" and "Verify replicated chain"
 * buttons. The desktop transport has no verify calls, so the working path is
 * driven over REST: GET /v1/audit/verify and GET /v1/audit/replicated/verify
 * (with ?tenant_id when the tenant filter is set), plus the failure path.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

async function openAudit(page: import("@playwright/test").Page): Promise<void> {
  await page.goto("/");
  await page.locator("aside").getByText("Audit Log", { exact: true }).click();
  await expect(page.getByRole("heading", { name: "Audit log", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Audit page chain verify (web/REST transport)", () => {
  test("reports a verified audit chain and a verified replicated chain", async ({ page }) => {
    let replicatedUrl = "";
    await page.route("**/v1/audit/verify", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ verified: true, files: 2, records: 41, genesis: true }),
      }),
    );
    await page.route("**/v1/audit/replicated/verify**", (route) => {
      replicatedUrl = route.request().url();
      return route.fulfill({
        status: 200,
        contentType: "application/json",
        // audit.ChainContinuityReport has no JSON tags: Go field names on the wire.
        body: JSON.stringify({ Verified: true, Records: 12, Head: 30, Low: 19, Genesis: false }),
      });
    });
    await openAudit(page);

    await page.getByTestId("audit-verify-chain").click();
    await expect(page.getByTestId("audit-chain-result")).toHaveText(
      "The audit chain verified: 41 record(s) in 2 file(s), back to its origin.",
    );

    await page.getByTestId("audit-verify-replicated").click();
    await expect(page.getByTestId("audit-replicated-result")).toHaveText(
      "The replicated chain verified: 12 event(s), sequence 19 to 30, from a pruned tail.",
    );
    expect(replicatedUrl).not.toContain("tenant_id");
  });

  test("reports a broken chain with its reason", async ({ page }) => {
    await page.route("**/v1/audit/verify", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ verified: false, reason: "record 7 hash mismatch", files: 1, records: 7, genesis: true }),
      }),
    );
    await openAudit(page);
    await page.getByTestId("audit-verify-chain").click();
    await expect(page.getByTestId("audit-chain-result")).toHaveText(
      "The audit chain did not verify: record 7 hash mismatch.",
    );
  });

  test("a failed replicated verify shows an error toast and no result", async ({ page }) => {
    await page.route("**/v1/audit/replicated/verify**", (route) =>
      route.fulfill({
        status: 500,
        contentType: "application/json",
        body: JSON.stringify({ error: "replicated chain unavailable" }),
      }),
    );
    await openAudit(page);
    await page.getByTestId("audit-verify-replicated").click();
    await expect(page.getByText(/The node did not verify the replicated chain/)).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByTestId("audit-replicated-result")).toHaveCount(0);
  });
});
