// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The auth factors page (web mode): pick a user, the list reads
 * /v1/users/factors/list?user_id=N, a factor opens as a sheet (deep link
 * ?sheet=factor-<factor id>), add sends the guarded AuthFactorAddRequest, relabel is
 * a PUT, revoke and delete ask first. PINs have no API and the page says so.
 */

import { webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { Page, Route } from "@playwright/test";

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

// The connect-time auth-factors nav probe lists user 0's factors; the shared
// fixture answers it, so the spec's routes hand it back.
function isNavProbe(url: URL): boolean {
  return url.pathname === "/v1/users/factors/list" && url.searchParams.get("user_id") === "0";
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
    if (isNavProbe(url)) {
      void route.fallback();
      return;
    }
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
    await expect(page).toHaveURL(/#\/access\/auth-factors\?sheet=factor-f-1/);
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

  test("switching the picked user closes an open Add factor sheet", async ({ page }) => {
    const seen = await mockFactors(page);
    // Registered after mockFactors, so it answers the user list: alice and bob.
    await page.route("**/users/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [
            { id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
            { id: "8", username: "bob", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
          ],
          total: 2,
          hasMore: false,
        }),
      });
    });
    await openFactors(page);
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "bob" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-user").selectOption("7");
    await expect(page.getByTestId("factors-table").getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-add").click();
    await expect(page.getByTestId("factor-sheet")).toBeVisible();
    await page.getByTestId("factor-type").selectOption("piv");
    await page.getByTestId("factor-label").fill("Alice badge");
    await page.getByTestId("factor-credential").fill("BAUG");

    // Alice's credential must not survive onto Bob's account.
    await page.getByTestId("factors-user").selectOption("8");
    await expect(page.getByTestId("factor-sheet")).toHaveCount(0);
    await expect(page).not.toHaveURL(/sheet=/);
    await expect.poll(() => seen.filter((s) => s.path === "/v1/users/factors/list" && s.query === "?user_id=8").length).toBe(1);

    await page.getByTestId("factors-add").click();
    await expect(page.getByTestId("factor-sheet")).toBeVisible();
    await expect(page.getByTestId("factor-label")).toHaveValue("");
    await expect(page.getByTestId("factor-credential")).toHaveValue("");
    expect(seen.filter((s) => s.method === "POST" && s.path === "/v1/users/factors")).toEqual([]);
  });

  test("switching the picked user closes an open factor record sheet", async ({ page }) => {
    await mockFactors(page);
    await page.route("**/users/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [
            { id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
            { id: "8", username: "bob", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
          ],
          total: 2,
          hasMore: false,
        }),
      });
    });
    await openFactors(page);
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "bob" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factors-user").selectOption("7");
    await page.getByTestId("factors-table").getByText("Work key").click();
    await expect(page.getByTestId("factor-sheet")).toBeVisible();
    await page.getByTestId("factors-user").selectOption("8");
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
      if (isNavProbe(url)) {
        void route.fallback();
        return;
      }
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

  test("drops a factor response for a user no longer picked", async ({ page }) => {
    await page.route("**/users/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [
            { id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
            { id: "8", username: "bob", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
          ],
          total: 2,
          hasMore: false,
        }),
      });
    });
    const aliceList = { factors: [FACTOR], total: 1, factor_set_version: 3 };
    const bobList = { factors: [{ ...FACTOR, id: "f-2", user_id: 8, label: "Bob key" }], total: 1, factor_set_version: 5 };
    let heldAlice: Route | null = null;
    let aliceDone = false;
    let failBob = false;
    await page.route("**/v1/users/factors/list**", async (route) => {
      const url = new URL(route.request().url());
      if (isNavProbe(url)) {
        await route.fallback();
        return;
      }
      const uid = url.searchParams.get("user_id");
      if (uid === "7" && heldAlice === null && !failBob) {
        heldAlice = route;
        return;
      }
      if (uid === "8" && failBob) {
        await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ error: "boom" }) });
        return;
      }
      await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(uid === "7" ? aliceList : bobList) });
      if (uid === "8" && heldAlice !== null) {
        const late: Route = heldAlice;
        await late.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(aliceList) });
        aliceDone = true;
      }
    });
    await openFactors(page);
    const table = page.getByTestId("factors-table");
    await page.getByTestId("factors-user").selectOption("7");
    await page.getByTestId("factors-user").selectOption("8");
    await expect(table.getByText("Bob key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect.poll(() => aliceDone).toBe(true);
    // Let the late response reach the page before checking it was dropped.
    await page.evaluate(() => new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(() => r(null)))));
    await expect(table.getByText("Bob key")).toBeVisible();
    await expect(page.getByText("Work key")).toHaveCount(0);

    // A failed load for the next user leaves none of the previous user's rows.
    await page.getByTestId("factors-user").selectOption("7");
    await expect(table.getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    failBob = true;
    await page.getByTestId("factors-user").selectOption("8");
    await expect(page.getByTestId("factors-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page.getByText("Work key")).toHaveCount(0);
  });

  test("picking user A then user B lists A's factors, then B's", async ({ page }) => {
    await page.route("**/users/list**", (route) => {
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [
            { id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
            { id: "8", username: "bob", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
          ],
          total: 2,
          hasMore: false,
        }),
      });
    });
    const asked: string[] = [];
    await page.route("**/v1/users/factors/list**", (route) => {
      const url = new URL(route.request().url());
      if (isNavProbe(url)) {
        void route.fallback();
        return;
      }
      const uid = url.searchParams.get("user_id") ?? "";
      asked.push(uid);
      const factor = uid === "7" ? FACTOR : { ...FACTOR, id: "f-2", user_id: 8, label: "Bob key" };
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ factors: [factor], total: 1, factor_set_version: 1 }),
      });
    });
    await openFactors(page);
    const table = page.getByTestId("factors-table");
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "bob" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    // The first pick requests the picked user's factors (no empty-ID skip).
    await page.getByTestId("factors-user").selectOption("7");
    await expect(table.getByText("Work key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(asked).toEqual(["7"]);
    await page.getByTestId("factors-user").selectOption("8");
    await expect(table.getByText("Bob key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(table.getByText("Work key")).toHaveCount(0);
    expect(asked).toEqual(["7", "8"]);
  });

  test("the user picker lists every page of users", async ({ page }) => {
    const queries: string[] = [];
    await page.route("**/users/list**", (route) => {
      const url = new URL(route.request().url());
      queries.push(url.search);
      const second = url.searchParams.get("page") === "2";
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          users: [
            second
              ? { id: "9", username: "carol", tenantID: "default", roleIDs: [], lifecycle: "active", system: false }
              : { id: "7", username: "alice", tenantID: "default", roleIDs: [], lifecycle: "active", system: false },
          ],
          total: 101,
          hasMore: !second,
        }),
      });
    });
    const asked: string[] = [];
    await page.route("**/v1/users/factors/list**", (route) => {
      const url = new URL(route.request().url());
      if (isNavProbe(url)) {
        void route.fallback();
        return;
      }
      asked.push(url.searchParams.get("user_id") ?? "");
      void route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({ factors: [{ ...FACTOR, id: "f-3", user_id: 9, label: "Carol key" }], total: 1, factor_set_version: 1 }),
      });
    });
    await openFactors(page);
    await expect(page.getByTestId("factors-user").locator("option", { hasText: "carol" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    expect(queries).toContain("?page=2&pageSize=100");
    await page.getByTestId("factors-user").selectOption("9");
    await expect(page.getByTestId("factors-table").getByText("Carol key")).toBeVisible({ timeout: LOAD_TIMEOUT });
    expect(asked).toEqual(["9"]);
  });

  test("relabels with a PUT", async ({ page }) => {
    const seen = await mockFactors(page);
    await page.goto("/#/access/auth-factors?sheet=factor-f-1");
    await expect(page.getByTestId("factor-label")).toHaveValue("Work key", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factor-label").fill("Backup key");
    await page.getByTestId("factor-save").click();
    await expect.poll(() => seen.filter((s) => s.method === "PUT").map((s) => s.path)).toEqual(["/v1/users/factors/f-1/label"]);
    expect(JSON.parse(seen.find((s) => s.method === "PUT")!.body)).toEqual({ label: "Backup key" });
  });

  test("revoke and delete ask first", async ({ page }) => {
    const seen = await mockFactors(page);
    await page.goto("/#/access/auth-factors?sheet=factor-f-1");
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

    await page.goto("/#/access/auth-factors?sheet=factor-f-1");
    await expect(page.getByTestId("factor-label")).toHaveValue("Work key", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("factor-delete").click();
    await page.getByTestId("factor-confirm").getByRole("button", { name: "Delete record" }).click();
    await expect.poll(() => seen.filter((s) => s.path === "/v1/users/factors/delete").length).toBe(1);
    expect(JSON.parse(seen.find((s) => s.path === "/v1/users/factors/delete")!.body)).toEqual({ factor_id: "f-1" });
  });
});
