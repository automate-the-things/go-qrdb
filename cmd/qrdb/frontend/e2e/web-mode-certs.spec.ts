// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The certificates page in web mode (REST mock): the server's list, issue
 * from a pasted CSR (a key is never generated in the browser), a deep link to
 * one certificate's sheet, and a REST error on issue.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const FAR = new Date(Date.now() + 300 * 86_400_000).toISOString();
const ISSUED = new Date(Date.now() - 65 * 86_400_000).toISOString();

const CERTS = [
  { serial: "a1b2", username: "alice", tenantID: "default", issuedAt: ISSUED, expiresAt: FAR, revoked: false },
  { serial: "c3d4", username: "bob", tenantID: "default", issuedAt: ISSUED, expiresAt: FAR, revoked: true },
];

const CSR = "-----BEGIN CERTIFICATE REQUEST-----\nMIIBcsr\n-----END CERTIFICATE REQUEST-----";

async function mockList(page: Page): Promise<void> {
  await page.route("**/certs/list**", (route) => {
    void route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ certs: CERTS }) });
  });
}

async function openCerts(page: Page, hash = ""): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Dashboard")).toBeVisible({ timeout: LOAD_TIMEOUT });
  if (hash === "") {
    await page.locator("aside").getByText("Certificates").click();
  } else {
    await page.evaluate((h) => (window.location.hash = h), hash);
  }
  await expect(page.getByRole("heading", { name: "Certificates", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

function toast(page: Page, text: string) {
  return page.locator('[role="alert"]').filter({ hasText: text }).last();
}

test.describe("Web mode - certificates", () => {
  test("lists the server's certificates with their status", async ({ page }) => {
    await mockList(page);
    await openCerts(page);
    const table = page.getByTestId("certs-table");
    await expect(table.locator("tbody tr").filter({ hasText: "alice" })).toContainText("Active", { timeout: LOAD_TIMEOUT });
    await expect(table.locator("tbody tr").filter({ hasText: "bob" })).toContainText("Revoked");
  });

  test("a deep link opens one certificate's sheet", async ({ page }) => {
    await mockList(page);
    await openCerts(page, "#/access/certificates?sheet=a1b2");
    const detail = page.getByTestId("cert-detail");
    await expect(detail).toContainText("alice", { timeout: LOAD_TIMEOUT });
    await expect(detail).toContainText("Active");
    await expect(page.getByTestId("cert-revoke")).toBeVisible();
  });

  test("issue needs a CSR in the browser and posts it", async ({ page }) => {
    await mockList(page);
    const bodies: string[] = [];
    await page.route("**/certs/issue", (route) => {
      bodies.push(route.request().postData() ?? "");
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          userID: "7",
          username: "carol",
          tenantID: "default",
          certPEM: "-----BEGIN CERTIFICATE-----\nMIIBcarol\n-----END CERTIFICATE-----",
          serial: "e5f6",
          thumbprint: "T",
          notAfter: FAR,
        }),
      });
    });
    await openCerts(page);
    await page.getByTestId("certs-issue").click();
    await page.getByTestId("cert-issue-username").fill("carol");
    await page.getByTestId("cert-issue-submit").click();
    await expect(page.getByTestId("cert-issue-sheet")).toContainText("Paste a CSR.");
    expect(bodies).toHaveLength(0);

    await page.getByTestId("cert-issue-csr").fill(CSR);
    await page.getByTestId("cert-issue-submit").click();
    await expect(toast(page, "Issued a certificate for carol")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-issued-pem")).toHaveValue(/MIIBcarol/);
    await expect(page.getByTestId("cert-issued-key")).toHaveCount(0);
    expect(bodies).toHaveLength(1);
    const sent = JSON.parse(bodies[0]) as Record<string, unknown>;
    expect(sent["username"]).toBe("carol");
    expect(sent["csrPEM"]).toBe(CSR);
  });

  test("a REST error on issue shows the server's message", async ({ page }) => {
    await mockList(page);
    await page.route("**/certs/issue", (route) => {
      void route.fulfill({ status: 404, contentType: "application/json", body: JSON.stringify({ error: "user not found: nobody" }) });
    });
    await openCerts(page);
    await page.getByTestId("certs-issue").click();
    await page.getByTestId("cert-issue-username").fill("nobody");
    await page.getByTestId("cert-issue-csr").fill(CSR);
    await page.getByTestId("cert-issue-submit").click();
    await expect(toast(page, "user not found: nobody")).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("cert-issue-username")).toHaveValue("nobody");
  });
});
