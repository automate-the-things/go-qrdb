// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Web-mode Keys and seal: the tenant keyring (/v1/dek/*), the recovery key
 * (/v1/barrier/recovery*) and a credential's rotation policy
 * (/v1/credentials/<name>/rotation-policy), served as the REST wire answers.
 * The desktop client has no binding for these, so the Wails-mock specs only
 * see the "this client cannot" notices.
 */

import type { Page, Route } from "@playwright/test";
import { webTest as test, expect, defaultWebMockState, type WebMockState } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

const passphraseState: WebMockState = {
  ...defaultWebMockState,
  sealStatus: { ...defaultWebMockState.sealStatus, strategy: "passphrase" },
};

const shamirState: WebMockState = {
  ...defaultWebMockState,
  sealStatus: { ...defaultWebMockState.sealStatus, strategy: "shamir" },
};

function json(route: Route, body: unknown, status = 200): void {
  void route.fulfill({ status, contentType: "application/json", body: JSON.stringify(body) });
}

async function openKeys(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Seal Manager", { exact: true }).click();
  await expect(page.getByRole("heading", { name: "Keys and seal" })).toBeVisible({ timeout: LOAD_TIMEOUT });
}

interface DEKVersion {
  version: number;
  createdAt: string;
  retiredAt?: string;
  providerId?: string;
  keyRef?: string;
}

/** Serves one tenant keyring that rotate and retire change, and records each request body. */
async function routeDEK(page: Page, bodies: Record<string, unknown>[]): Promise<void> {
  let current = 2;
  const versions: DEKVersion[] = [
    { version: 1, createdAt: "2026-01-01T00:00:00Z", providerId: "local", keyRef: "acme/1" },
    { version: 2, createdAt: "2026-02-01T00:00:00Z", providerId: "local", keyRef: "acme/2" },
  ];
  const status = (): unknown => ({ tenantId: "acme", algorithm: "AES-256-GCM", currentVersion: current, versions });
  await page.route("**/v1/dek/**", (route) => {
    const req = route.request();
    const path = new URL(req.url()).pathname;
    if (req.method() === "POST") bodies.push((req.postDataJSON() ?? {}) as Record<string, unknown>);
    switch (path) {
      case "/v1/dek/status":
        json(route, status());
        return;
      case "/v1/dek/rotate":
        current += 1;
        versions.push({ version: current, createdAt: "2026-03-01T00:00:00Z", providerId: "local", keyRef: `acme/${current}` });
        json(route, status());
        return;
      case "/v1/dek/retire": {
        const v = (req.postDataJSON() as { version: number }).version;
        const found = versions.find((x) => x.version === v);
        if (found) {
          found.retiredAt = "2026-03-02T00:00:00Z";
          delete found.providerId;
          delete found.keyRef;
        }
        json(route, status());
        return;
      }
      case "/v1/dek/rewrap":
        json(route, { ciphertext: "cmV3cmFwcGVk", fromVersion: 1, toVersion: current });
        return;
      default:
        json(route, { error: "not found" }, 404);
    }
  });
}

test.describe("Web mode - tenant keys", () => {
  test.use({ webMockState: passphraseState });

  test("shows the keyring, rotates it and retires an old version", async ({ page }) => {
    const bodies: Record<string, unknown>[] = [];
    await routeDEK(page, bodies);
    await openKeys(page);

    const card = page.getByTestId("tenant-keys-card");
    await expect(card.getByTestId("tenant-keys-summary")).toContainText("acme", { timeout: LOAD_TIMEOUT });
    await expect(card.getByTestId("tenant-keys-summary")).toContainText("AES-256-GCM");
    await expect(card.getByTestId("tenant-keys-versions-row")).toHaveCount(2);

    await card.getByTestId("tenant-keys-rotate").click();
    await expect(page.getByText("Rotated to version 3")).toBeVisible({ timeout: 5_000 });
    await expect(card.getByTestId("tenant-keys-versions-row")).toHaveCount(3);

    await card.getByRole("button", { name: "Retire version 1" }).click();
    await card.getByTestId("tenant-keys-retire-confirm").click();
    await expect(page.getByText("Version 1 retired")).toBeVisible({ timeout: 5_000 });
    await expect(card.getByTestId("tenant-keys-versions-row").filter({ hasText: "Retired" })).toHaveCount(1);
    expect(bodies.at(-1)).toEqual({ version: 1 });
  });

  test("loads another tenant's keyring by name", async ({ page }) => {
    const seen: string[] = [];
    await routeDEK(page, []);
    page.on("request", (r) => {
      if (r.url().includes("/v1/dek/status")) seen.push(new URL(r.url()).search);
    });
    await openKeys(page);

    await page.getByTestId("tenant-keys-tenant").fill("acme");
    await page.getByTestId("tenant-keys-load").click();
    await expect.poll(() => seen).toContain("?tenant_id=acme");
  });

  test("the rewrap sheet has a deep link", async ({ page }) => {
    await routeDEK(page, []);
    await openKeys(page);

    await page.getByTestId("tenant-keys-rewrap-open").click();
    await expect(page).toHaveURL(/sheet=rewrap/);
    await expect(page.getByRole("dialog")).toBeVisible();
  });

  test("a server error reads as a danger notice", async ({ page }) => {
    await page.route("**/v1/dek/status", (route) => json(route, { error: "tenant not found" }, 404));
    await openKeys(page);

    await expect(page.getByTestId("tenant-keys-card")).toContainText("Check the tenant name and load again", {
      timeout: LOAD_TIMEOUT,
    });
  });
});

// An initialized, unsealed barrier with protection none: tenant key
// wrapping is independent of it (docs/tenant-dek/user.md).
const noneState: WebMockState = {
  ...defaultWebMockState,
  sealStatus: { ...defaultWebMockState.sealStatus, initialized: true, sealed: false, strategy: "none" },
};

test.describe("Web mode - tenant keys under barrier none", () => {
  test.use({ webMockState: noneState });

  test("shows the tenant keyring and hides the passphrase change", async ({ page }) => {
    await routeDEK(page, []);
    await openKeys(page);

    const card = page.getByTestId("tenant-keys-card");
    await expect(card.getByTestId("tenant-keys-summary")).toContainText("acme", { timeout: LOAD_TIMEOUT });
    await expect(card.getByTestId("tenant-keys-versions-row")).toHaveCount(2);
    await expect(page.getByTestId("change-passphrase-card")).toHaveCount(0);
  });
});

test.describe("Web mode - tenant keys with the seal subsystem disabled", () => {
  test("shows the tenant keyring when /v1/barrier/status is 404", async ({ page }) => {
    // A server without the barrier service answers 404 on the status
    // route; the DEK service is wired regardless and decides on its own.
    await page.unroute("**/v1/barrier/status");
    await page.route("**/v1/barrier/status", (route) => {
      void route.fulfill({
        status: 404,
        contentType: "text/plain",
        body: "404 page not found",
      });
    });
    await routeDEK(page, []);
    await openKeys(page);

    const card = page.getByTestId("tenant-keys-card");
    await expect(card.getByTestId("tenant-keys-summary")).toContainText("acme", { timeout: LOAD_TIMEOUT });
    await expect(card.getByTestId("tenant-keys-versions-row")).toHaveCount(2);
    await expect(page.getByTestId("change-passphrase-card")).toHaveCount(0);
  });
});

test.describe("Web mode - recovery key", () => {
  test.use({ webMockState: shamirState });

  test("generates and destroys the recovery key", async ({ page }) => {
    let hasKeys = false;
    let generated: Record<string, unknown> | null = null;
    let generatePin: string | null = null;
    let deletePin: string | null = null;
    await page.route("**/v1/barrier/officers", (route) => json(route, { officers: [] }));
    await page.route("**/v1/barrier/recovery**", (route) => {
      const req = route.request();
      const path = new URL(req.url()).pathname;
      if (path === "/v1/barrier/recovery/status") {
        json(route, { hasKeys });
      } else if (path === "/v1/barrier/recovery/generate") {
        generated = req.postDataJSON() as Record<string, unknown>;
        generatePin = req.headers()["x-qrdb-so-pin"] ?? null;
        hasKeys = true;
        json(route, { threshold: 2, total: 3, shareCount: 3 });
      } else if (path === "/v1/barrier/recovery" && req.method() === "DELETE") {
        deletePin = req.headers()["x-qrdb-so-pin"] ?? null;
        hasKeys = false;
        void route.fulfill({ status: 204 });
      } else {
        json(route, { error: "not found" }, 404);
      }
    });
    await openKeys(page);

    const card = page.getByTestId("recovery-officers-card");
    await expect(card.getByTestId("recovery-key-status")).toHaveText(/No recovery key/, { timeout: LOAD_TIMEOUT });

    await card.getByTestId("recovery-generate-toggle").click();
    await card.getByTestId("recovery-threshold").fill("2");
    await card.getByTestId("recovery-generate-btn").click();
    await expect(page.getByText("Recovery key generated: 2 of 3 shares")).toBeVisible({ timeout: 5_000 });
    expect(generated).toEqual({ threshold: 2 });
    expect(generatePin).toBeNull();
    await expect(card.getByTestId("recovery-key-status")).toHaveText(/Recovery key generated/);

    await card.getByTestId("recovery-delete-btn").click();
    await card.getByTestId("recovery-delete-confirm").click();
    await expect(page.getByText("Recovery key destroyed")).toBeVisible({ timeout: 5_000 });
    expect(deletePin).toBeNull();
    await expect(card.getByTestId("recovery-key-status")).toHaveText(/No recovery key/);

    // With auth.so_dual_factor the SO middleware reads the PIN header, so
    // both mutations send X-QRDB-SO-PIN (and generate the body so_pin too).
    await card.getByTestId("recovery-generate-toggle").click();
    await card.getByTestId("recovery-threshold").fill("2");
    await card.getByTestId("recovery-so-pin").fill("1234");
    await card.getByTestId("recovery-generate-btn").click();
    await expect(card.getByTestId("recovery-key-status")).toHaveText(/Recovery key generated/, { timeout: 5_000 });
    expect(generated).toEqual({ threshold: 2, so_pin: "1234" });
    expect(generatePin).toBe("1234");

    await card.getByTestId("recovery-delete-btn").click();
    await card.getByTestId("recovery-delete-so-pin").fill("5678");
    await card.getByTestId("recovery-delete-confirm").click();
    await expect(card.getByTestId("recovery-key-status")).toHaveText(/No recovery key/, { timeout: 5_000 });
    expect(deletePin).toBe("5678");
  });
});

test.describe("Web mode - credential rotation policy", () => {
  test("reads and saves the rotation policy", async ({ page }) => {
    let saved: Record<string, unknown> | null = null;
    await page.route("**/v1/credentials**", (route) => {
      const req = route.request();
      const path = new URL(req.url()).pathname;
      switch (path) {
        case "/v1/credentials":
          json(route, { names: ["db-password"] });
          return;
        case "/v1/credentials/strategy":
          json(route, { strategy: "manual" });
          return;
        case "/v1/credentials/db-password/versions":
          json(route, { name: "db-password", versions: [{ version: 1, is_current: true, created_at_unix: 1_700_000_000 }] });
          return;
        case "/v1/credentials/db-password/rotation-policy":
          if (req.method() === "PUT") {
            saved = req.postDataJSON() as Record<string, unknown>;
            void route.fulfill({ status: 204 });
          } else {
            json(route, saved ?? { name: "db-password", enabled: false, interval: "720h", retainVersions: 2 });
          }
          return;
        default:
          json(route, { error: "not found" }, 404);
      }
    });
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.locator("aside").getByText("Credentials", { exact: true }).click();
    await page.getByTestId("credentials-table-row").first().click();

    const policy = page.getByTestId("credential-policy");
    await expect(policy.getByTestId("credential-policy-interval")).toHaveValue("720h", { timeout: LOAD_TIMEOUT });
    await policy.getByTestId("credential-policy-enabled").click();
    await policy.getByTestId("credential-policy-interval").fill("24h");
    await policy.getByTestId("credential-policy-retain").fill("3");
    await policy.getByTestId("credential-policy-save").click();

    await expect(page.getByText('Rotation policy of "db-password" saved')).toBeVisible({ timeout: 5_000 });
    // The request body is the snake_case wire form.
    expect(saved).toEqual({ name: "db-password", enabled: true, interval: "24h", retain_versions: 3 });
  });
});
