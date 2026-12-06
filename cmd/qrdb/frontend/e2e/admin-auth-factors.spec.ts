// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import { test, expect, secondLaunchEmbeddedState, holdCall, releaseCall } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

type MockMain = {
  go: {
    main: {
      UserBinding: { Create: (req: { username: string }) => Promise<{ id: string }> };
      AuthFactorBinding: {
        Add: (req: Record<string, unknown>) => Promise<unknown>;
        List: (userID: string) => Promise<{ factors: { label: string }[] }>;
      };
    };
  };
};

/** Creates users through the mock binding, in order, and returns their ids. */
async function seedUsers(page: Page, names: string[]): Promise<string[]> {
  return page.evaluate(async (list: string[]) => {
    const w = window as unknown as MockMain;
    const ids: string[] = [];
    for (const username of list) ids.push((await w.go.main.UserBinding.Create({ username })).id);
    return ids;
  }, names);
}

/** Enrols one mTLS factor for a user through the mock binding. */
async function seedFactor(page: Page, userId: string, label: string): Promise<void> {
  await page.evaluate(
    ({ uid, l }: { uid: string; l: string }) => {
      const w = window as unknown as MockMain;
      return w.go.main.AuthFactorBinding.Add({ user_id: uid, type: "mtls", label: l, credential: "AQI=" });
    },
    { uid: userId, l: label },
  );
}

async function openHome(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

async function openAuthFactors(page: Page): Promise<void> {
  await page.locator("aside").getByText("Auth Factors").click();
  await expect(page.getByTestId("auth-factors-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Admin - Auth Factors", () => {
  test.use({ mockState: secondLaunchEmbeddedState });

  test("switching users drops the previous user's factors before the new list arrives", async ({ page }) => {
    await openHome(page);
    const [alice, bob] = await seedUsers(page, ["af-alice", "af-bob"]);
    await seedFactor(page, alice!, "alice-laptop");
    await openAuthFactors(page);

    const table = page.getByTestId("auth-factors-table");
    await expect(table.getByText("alice-laptop")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await holdCall(page, "AuthFactorBinding.List");
    await page.getByTestId("auth-factors-user").selectOption(bob!);
    // Bob's list is still in flight: none of Alice's rows may be shown,
    // so none can be opened and revoked under Bob's name.
    await expect(table.getByText("alice-laptop")).toHaveCount(0);
    expect(await releaseCall(page, "AuthFactorBinding.List")).toBe(1);
    await expect(table.getByText("af-bob has no auth factors yet.")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });

  test("offers accounts past the first page of users", async ({ page }) => {
    await openHome(page);
    const names = Array.from({ length: 101 }, (_, i) => `af-page-${String(i).padStart(3, "0")}`);
    const ids = await seedUsers(page, names);
    const last = ids[ids.length - 1]!;
    await seedFactor(page, last, "last-user-key");
    await openAuthFactors(page);

    const select = page.getByTestId("auth-factors-user");
    await expect(select.locator("option", { hasText: "af-page-100" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await select.selectOption(last);
    await expect(page.getByTestId("auth-factors-table").getByText("last-user-key")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
  });

  test("a user switch while a certificate is hashed enrols it for nobody", async ({ page }) => {
    await openHome(page);
    const [alice, bob] = await seedUsers(page, ["af-hash-alice", "af-hash-bob"]);
    await openAuthFactors(page);
    const select = page.getByTestId("auth-factors-user");
    await expect(select.locator("option", { hasText: "af-hash-bob" })).toHaveCount(1, { timeout: LOAD_TIMEOUT });
    await select.selectOption(alice!);

    // The certificate digest stays in flight until the test releases it.
    await page.evaluate(() => {
      const w = window as unknown as { __digest?: { calls: number; done: number; open: () => void } };
      const subtle = crypto.subtle;
      const real = subtle.digest.bind(subtle);
      let open = (): void => {};
      const gate = new Promise<void>((resolve) => {
        open = resolve;
      });
      const state = { calls: 0, done: 0, open };
      w.__digest = state;
      Object.defineProperty(subtle, "digest", {
        configurable: true,
        value: async (...args: Parameters<SubtleCrypto["digest"]>): Promise<ArrayBuffer> => {
          state.calls += 1;
          await gate;
          const out = await real(...args);
          state.done += 1;
          return out;
        },
      });
    });
    const digest = (key: "calls" | "done"): Promise<number> =>
      page.evaluate((k) => (window as unknown as { __digest: Record<string, number> }).__digest[k]!, key);

    await page.getByTestId("auth-factors-enrol").click();
    await page.getByTestId("auth-factor-label").fill("alice-cert");
    await page
      .getByTestId("auth-factor-credential")
      .fill("-----BEGIN CERTIFICATE-----AQIDBA==-----END CERTIFICATE-----");
    await page.getByTestId("auth-factor-enrol-submit").click();
    await expect.poll(() => digest("calls"), { timeout: LOAD_TIMEOUT }).toBe(1);

    // Alice's certificate is still being hashed when the operator switches to Bob.
    await select.selectOption(bob!);
    await page.evaluate(() => (window as unknown as { __digest: { open: () => void } }).__digest.open());
    await expect.poll(() => digest("done"), { timeout: LOAD_TIMEOUT }).toBe(1);
    // Give an abandoned continuation time to reach the binding, were it to.
    await page.waitForTimeout(300);

    const labels = await page.evaluate(
      async (ids: string[]) => {
        const w = window as unknown as MockMain;
        const out: string[] = [];
        for (const id of ids) {
          for (const f of (await w.go.main.AuthFactorBinding.List(id)).factors) out.push(`${id}:${f.label}`);
        }
        return out;
      },
      [alice!, bob!],
    );
    expect(labels).toEqual([]);
    await expect(page.getByTestId("auth-factors-table").getByText("af-hash-bob has no auth factors yet.")).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
  });
});

// Factor permissions do not include users:list: a caller refused the user
// directory still lists and enrols factors by naming the account.
test.describe("Admin - Auth Factors without the user directory", () => {
  test.use({
    mockState: { ...secondLaunchEmbeddedState, errors: { "UserBinding.List": "permission denied: users:list" } },
  });

  test("lists and enrols an account's factors by its ID", async ({ page }) => {
    await openHome(page);
    const [carol] = await seedUsers(page, ["af-nodir-carol"]);
    await seedFactor(page, carol!, "carol-laptop");
    await openAuthFactors(page);

    const idInput = page.getByTestId("auth-factors-user-id");
    await expect(idInput).toBeVisible({ timeout: LOAD_TIMEOUT });
    await idInput.fill(carol!);
    await page.getByTestId("auth-factors-user-id-open").click();
    const table = page.getByTestId("auth-factors-table");
    await expect(table.getByText("carol-laptop")).toBeVisible({ timeout: LOAD_TIMEOUT });

    await page.getByTestId("auth-factors-enrol").click();
    await page.getByTestId("auth-factor-label").fill("carol-key");
    await page.getByTestId("auth-factor-credential").fill("AQIDBA==");
    await page.getByTestId("auth-factor-enrol-submit").click();
    await expect(table.getByText("carol-key")).toBeVisible({ timeout: LOAD_TIMEOUT });

    const labels = await page.evaluate(async (id: string) => {
      const w = window as unknown as MockMain;
      return (await w.go.main.AuthFactorBinding.List(id)).factors.map((f) => f.label).sort();
    }, carol!);
    expect(labels).toEqual(["carol-key", "carol-laptop"]);
  });
});
