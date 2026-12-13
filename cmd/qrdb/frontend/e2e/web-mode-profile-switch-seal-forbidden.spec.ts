// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Web mode, go-qrdb#2331: switching from a profile whose seal status is
 * readable to one whose server refuses it (403, a role without seal:status)
 * connects, but the seal state is unknown. The badge and the seal sheet must
 * say so, and never show the previous server's encryption state as known.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page, Route } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;
const SECOND = "https://second-server.test:9443";
const PROFILES_KEY = "qrdb:profiles:v1";
const ACTIVE_KEY = "qrdb:active-profile:v1";
const UNPREFIXED = /^\/(health|healthz|livez|readyz|ready|version)$/;
const CORS = { "access-control-allow-origin": "*" };

function json(route: Route, status: number, body: unknown): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", headers: CORS, body: JSON.stringify(body) });
}

/**
 * Answers every /v1 and unprefixed startup call to origin as a healthy
 * server. A readable server reports an unsealed Shamir barrier; a refusing
 * one answers its node barrier status with 403.
 */
async function mockServer(page: Page, origin: string, sealStatusReadable: boolean): Promise<void> {
  await page.route(
    (url) => url.origin === origin && (url.pathname.startsWith("/v1/") || UNPREFIXED.test(url.pathname)),
    async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path === "/v1/barrier/status" && !sealStatusReadable) {
        await json(route, 403, { error: "permission denied: seal:status" });
        return;
      }
      let body: unknown = {
        sealed: false,
        initialized: true,
        strategy: "shamir",
        hardware_backed: false,
        shamir_threshold: 2,
        shamir_total: 3,
      };
      if (path.includes("database")) body = { databases: [] };
      if (path.includes("credentials")) body = { names: [], strategy: "manual" };
      if (path.includes("health")) body = { status: "ok" };
      await json(route, 200, body);
    },
  );
}

/** Persists the built-in profile (A, the page origin) and SECOND (B), A active. */
async function saveProfiles(page: Page, pageOrigin: string): Promise<void> {
  const profiles = [
    {
      id: "self",
      name: "This Server",
      type: "external",
      external: { transport: "rest", address: pageOrigin },
      builtin: true,
      createdAt: "2026-01-01T00:00:00Z",
    },
    {
      id: "second",
      name: "Second",
      type: "external",
      external: { transport: "rest", address: SECOND },
      createdAt: "2026-01-01T00:00:00Z",
    },
  ];
  await page.addInitScript(
    ({ key, activeKey, value }) => {
      localStorage.setItem(key, value);
      localStorage.setItem(activeKey, "self");
    },
    { key: PROFILES_KEY, activeKey: ACTIVE_KEY, value: JSON.stringify(profiles) },
  );
}

test("a switch to a profile refused seal status shows the seal state as unknown", async ({ page, baseURL }) => {
  const pageOrigin = new URL(baseURL ?? "http://127.0.0.1:5173").origin;
  await mockServer(page, pageOrigin, true);
  await mockServer(page, SECOND, false);
  // CORS preflights for B; registered last so it runs first.
  await page.route(`${SECOND}/**`, async (route) => {
    if (route.request().method() === "OPTIONS") {
      await route.fulfill({
        status: 204,
        headers: {
          ...CORS,
          "access-control-allow-headers": "*",
          "access-control-allow-methods": "GET,POST,PUT,DELETE,OPTIONS",
        },
      });
      return;
    }
    await route.fallback();
  });
  await saveProfiles(page, pageOrigin);

  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  // A's seal state is read: an unsealed Shamir barrier.
  const badge = page.getByTestId("context-seal");
  await expect(badge).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("context-signet")).toHaveAttribute("data-state", "unsealed");

  await page.locator("aside").getByText("Second", { exact: true }).first().click();

  // The 403 lets B connect and become active.
  await expect
    .poll(() => page.evaluate((k) => localStorage.getItem(k), ACTIVE_KEY), { timeout: LOAD_TIMEOUT })
    .toBe("second");
  await expect(page.locator(".breadcrumbs").getByText("Second")).toBeVisible({ timeout: LOAD_TIMEOUT });

  // B's seal state is unknown: not A's "Unsealed", and not "Not encrypted".
  const signet = page.getByTestId("context-signet");
  await expect(signet).toHaveAttribute("data-state", "unknown", { timeout: LOAD_TIMEOUT });
  await expect(badge).not.toContainText("Unsealed");
  await expect(badge).not.toContainText("Not encrypted");

  // The seal sheet says unknown too, with none of A's Shamir detail.
  await signet.click();
  const sheet = page.getByTestId("seal-sheet");
  await expect(sheet).toBeVisible();
  await expect(sheet).toContainText("Unknown: this server's seal status could not be read.");
  await expect(sheet).not.toContainText("Shamir key shares");
  await expect(sheet).not.toContainText("needed to unseal");
});
