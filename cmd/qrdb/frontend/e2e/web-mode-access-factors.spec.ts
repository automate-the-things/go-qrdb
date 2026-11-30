// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The auth factors page (web mode): pick a user, the list reads
 * /v1/users/factors/list?user_id=N, a factor opens as a sheet (deep link
 * ?sheet=<factor id>), add sends the guarded AuthFactorAddRequest, relabel is
 * a PUT, revoke and delete ask first. PINs have no API and the page says so.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

const FACTOR = {
  id: "f-1",
  user_id: 7,
  type: "fido2",
  label: "Work key",
  credential: "AQID",
  metadata: { aaguid: "ee88" },
  registered_at: "2026-11-01T10:00:00Z",
};

interface Seen {
  method: string;
  path: string;
  query: string;
  body: string;
}

async function mockFactors(page: Page): Promise<Seen[]> {
  const seen: Seen[] = [];
  await page.route("**/users/list**", (route) => {
    void route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        users: [{ id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false }],
        total: 1,
        hasMore: false,
      }),
    });
  });
  await page.route("**/v1/users/factors**", (route) => {
    const req = route.request();
    const url = new URL(req.url());
    seen.push({ method: req.method(), path: url.pathname, query: url.search, body: req.postData() ?? "" });
    let body: unknown = { factor: FACTOR };
    if (url.pathname === "/v1/users/factors/list") body = { factors: [FACTOR], total: 1, factor_set_version: 3 };
    else if (req.method() === "DELETE") body = { status: "revoked" };
    else if (url.pathname === "/v1/users/factors/delete") body = { status: "deleted" };
    else if (url.pathname === "/v1/users/factors" && req.method() === "POST") body = { factor: FACTOR, factor_set_version: 4 };
    else if (req.method() === "PUT") body = { factor: { ...FACTOR, label: "Backup key" } };
    void route.fulfill({ status: req.method() === "POST" && url.pathname === "/v1/users/factors" ? 201 : 200, contentType: "application/json", body: JSON.stringify(body) });
  });
  return seen;
}

async function openFactors(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Auth factors", { exact: true }).click();
  await expect(page.getByTestId("factors-pick")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Web mode - auth factors", () => {
  test("lists a picked user's factors and says PINs have no API", async ({ page }) => {
    const seen = await mockFactors(page);
    await openFactors(page);
    await expect(page.getByTestId("factors-pin-note")).toContainText("qrdb barrier init");
    await expect(page.getByTestId("factors-add")).toBeDisabled();
    await page.getByTestId("factors-user").selectOption("7");
    const table = page.getByTestId("factors-table");
    await expect(table.getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(seen[0].path).toBe("/v1/users/factors/list");
    expect(seen[0].query).toBe("?user_id=7");
    await table.getByText("Work key").click();
    await expect(page).toHaveURL(/#\/access\/auth-factors\?sheet=f-1/);
    await expect(page.getByTestId("factor-details")).toContainText("aaguid");
  });

  test("adds a factor with the guards, after a credential error", async ({ page }) => {
    const seen = await mockFactors(page);
    await openFactors(page);
    await page.getByTestId("factors-user").selectOption("7");
    await expect(page.getByTestId("factors-table").getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-add").click();
    await expect(page).toHaveURL(/sheet=new/);
    await page.getByTestId("factor-type").selectOption("piv");
    await page.getByTestId("factor-label").fill("Badge");
    await page.getByTestId("factor-credential").fill("not base64!");
    await page.getByTestId("factor-save").click();
    await expect(page.getByText("Paste the factor's credential as base64.")).toBeVisible();

    await page.getByTestId("factor-credential").fill("BAUG");
    await page.getByTestId("factor-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "POST" && s.path === "/v1/users/factors").length).toBe(1);
    const sent = JSON.parse(seen.find((s) => s.method === "POST" && s.path === "/v1/users/factors")!.body) as unknown;
    expect(sent).toEqual({
      user_id: 7,
      type: "piv",
      credential: "BAUG",
      label: "Badge",
      if_no_active_type: true,
      expected_factor_set_version: 3,
    });
    await expect(page.getByTestId("factor-sheet")).toHaveCount(0);
  });

  test("lists and adds factors for exactly a user ID above 2^53", async ({ page }) => {
    // 120000000000004097 has no exact JS number (Number() gives ...4096).
    const big = "120000000000004097";
    const seen: Seen[] = [];
    const record = `{"id":"f-9","user_id":${big},"type":"totp","label":"Phone","credential":"AQID","registered_at":"2026-11-01T10:00:00Z"}`;
    await page.route("**/users/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [{ id: big, username: "bigid", tenantID: "default", roleIDs: [], lifecycle: "active", system: false }],
          total: 1,
          hasMore: false,
        }),
      });
    });
    await page.route("**/v1/users/factors**", (route) => {
      const req = route.request();
      const url = new URL(req.url());
      seen.push({ method: req.method(), path: url.pathname, query: url.search, body: req.postData() ?? "" });
      const list = url.pathname === "/v1/users/factors/list";
      void route.fulfill({
        status: list ? 200 : 201,
        contentType: "application/json",
        body: list ? `{"factors":[${record}],"total":1,"factor_set_version":1}` : `{"factor":${record},"factor_set_version":2}`,
      });
    });
    await openFactors(page);
    await page.getByTestId("factors-user").selectOption(big);
    await expect(page.getByTestId("factors-table").getByText("Phone")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(seen[0].query).toBe(`?user_id=${big}`);
    await page.getByTestId("factors-add").click();
    await page.getByTestId("factor-type").selectOption("piv");
    await page.getByTestId("factor-credential").fill("BAUG");
    await page.getByTestId("factor-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "POST").length).toBe(1);
    expect(seen.find((s) => s.method === "POST")!.body).toContain(`"user_id":${big},`);
  });

  test("relabels with a PUT", async ({ page }) => {
    const seen = await mockFactors(page);
    await page.goto("/#/access/auth-factors?sheet=f-1");
    await expect(page.getByTestId("factor-label")).toHaveValue("Work key", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factor-label").fill("Backup key");
    await page.getByTestId("factor-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "PUT").map((s) => s.path)).toEqual(["/v1/users/factors/f-1/label"]);
    expect(JSON.parse(seen.find((s) => s.method === "PUT")!.body)).toEqual({ label: "Backup key" });
  });

  test("revoke and delete ask first", async ({ page }) => {
    const seen = await mockFactors(page);
    await page.goto("/#/access/auth-factors?sheet=f-1");
    await expect(page.getByTestId("factor-label")).toHaveValue("Work key", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factor-force").click();
    await page.getByTestId("factor-revoke").click();
    const dialog = page.getByTestId("factor-confirm");
    await expect(dialog).toBeVisible();
    expect(seen.filter((s) => s.method === "DELETE")).toHaveLength(0);
    await dialog.getByRole("button", { name: "Revoke factor" }).click();
    await expect.poll(() => seen.filter((s) => s.method === "DELETE").map((s) => s.path + s.query)).toEqual([
      "/v1/users/factors/f-1?force=true",
    ]);

    await page.goto("/#/access/auth-factors?sheet=f-1");
    await expect(page.getByTestId("factor-label")).toHaveValue("Work key", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factor-delete").click();
    await page.getByTestId("factor-confirm").getByRole("button", { name: "Delete record" }).click();
    await expect.poll(() => seen.filter((s) => s.path === "/v1/users/factors/delete").length).toBe(1);
    expect(JSON.parse(seen.find((s) => s.path === "/v1/users/factors/delete")!.body)).toEqual({ factor_id: "f-1" });
  });
});
