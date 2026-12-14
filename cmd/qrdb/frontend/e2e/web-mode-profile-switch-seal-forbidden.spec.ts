// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Web mode (#2331): switching from a profile whose seal status is readable
 * to one whose server refuses it (403, a role without seal-status) connects,
 * and the seal state is unknown: the context bar's signet and the seal sheet
 * never show the previous server's encryption state as the new server's.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page, Route } from "@playwright/test";

const LOAD_TIMEOUT = 15_000;
const SECOND = "https://second-server.test:9443";
const PROFILES_KEY = "qrdb:profiles:v1";
const ACTIVE_KEY = "qrdb:active-profile:v1";
const UNPREFIXED = /^\/(health|healthz|livez|readyz|ready|version)$/;
const CORS = { "access-control-allow-origin": "*" };

function json(route: Route, body: unknown, status = 200): Promise<void> {
  return route.fulfill({ status, contentType: "application/json", headers: CORS, body: JSON.stringify(body) });
}

/**
 * Answers every /v1 and unprefixed startup call to origin as a healthy
 * server. A readable server reports an unsealed passphrase barrier; an
 * unreadable one refuses the seal status with 403.
 */
async function mockServer(page: Page, origin: string, sealReadable: boolean): Promise<void> {
  await page.route(
    (url) => url.origin === origin && (url.pathname.startsWith("/v1/") || UNPREFIXED.test(url.pathname)),
    async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path.includes("database")) return json(route, { databases: [] });
      if (path.includes("credentials")) return json(route, { names: [], strategy: "manual" });
      if (path.includes("health")) return json(route, { status: "ok" });
      if (!sealReadable && (path.includes("seal") || path.includes("barrier"))) {
        return json(route, { error: "permission denied: seal:status", code: "forbidden" }, 403);
      }
      return json(route, { sealed: false, initialized: true, strategy: "passphrase", hardware_backed: false });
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

test("switching to a profile that refuses seal status shows the seal state unknown", async ({ page, baseURL }) => {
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
  // A's seal state is read: an unsealed passphrase barrier.
  const signet = page.getByTestId("context-signet");
  await expect(signet).toHaveAttribute("data-state", "unsealed", { timeout: LOAD_TIMEOUT });

  await page.locator("aside").getByText("Second", { exact: true }).first().click();

  // B connects and is the active profile, though it refuses seal status.
  await expect
    .poll(() => page.evaluate((k) => localStorage.getItem(k), ACTIVE_KEY), { timeout: LOAD_TIMEOUT })
    .toBe("second");
  await expect(page.locator(".breadcrumbs").getByText("Second")).toBeVisible({ timeout: LOAD_TIMEOUT });

  // The signet says unknown, never A's "unsealed".
  await expect(signet).toHaveAttribute("data-state", "unknown", { timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("context-seal")).not.toContainText("Unsealed");

  // The seal sheet says unknown too, not A's strategy.
  await signet.click();
  const sheet = page.getByTestId("seal-sheet");
  await expect(sheet).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(sheet).toContainText("Unknown");
  await expect(sheet).not.toContainText("Passphrase");
  await expect(sheet).not.toContainText("Unsealed");
});
