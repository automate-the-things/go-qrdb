// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * shell.spec.ts (mocked tier)
 *
 * The app shell (docs/gui/design.md, Shell): the hash router keeps the page in
 * the URL and follows back and forward, the command palette goes to a page by
 * name, the signet opens the seal sheet, and below 900px the rail is a drawer.
 */

import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

test.use({ mockState: secondLaunchEmbeddedState });

function currentPage(page: Page) {
  return page.getByTestId("scope-switcher").locator('[aria-current="page"]');
}

async function openApp(page: Page, hash = ""): Promise<void> {
  await page.goto(`/${hash}`);
  await expect(page.getByTestId("rail")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Shell", () => {
  test("a rail page writes its route to the hash and back returns to the last one", async ({ page }) => {
    await openApp(page);
    await expect(currentPage(page)).toHaveText("Home", { timeout: LOAD_TIMEOUT });

    await page.getByTestId("rail").getByRole("button", { name: "Users", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Users");
    await expect(page).toHaveURL(/#\/access\/users$/);

    await page.getByTestId("rail").getByRole("button", { name: "Roles", exact: true }).click();
    await expect(page).toHaveURL(/#\/access\/roles$/);

    await page.goBack();
    await expect(currentPage(page)).toHaveText("Users");
    await page.goForward();
    await expect(currentPage(page)).toHaveText("Roles");
  });

  test("a deep link opens its page", async ({ page }) => {
    await openApp(page, "#/keys/seal");
    await expect(currentPage(page)).toHaveText("Seal Manager", { timeout: LOAD_TIMEOUT });
    await expect(
      page.getByTestId("rail").getByRole("button", { name: "Seal Manager", exact: true }),
    ).toHaveAttribute("aria-current", "page");
  });

  test("the command palette goes to a page by name and Escape closes it", async ({ page }) => {
    await openApp(page);
    await expect(currentPage(page)).toHaveText("Home", { timeout: LOAD_TIMEOUT });

    await page.keyboard.press("Control+k");
    const input = page.getByTestId("command-palette-input");
    await expect(input).toBeFocused();
    await input.fill("audit");
    await expect(page.getByTestId("command-palette-option")).toHaveCount(1);
    await input.press("Enter");
    await expect(page.getByTestId("command-palette")).toHaveCount(0);
    await expect(currentPage(page)).toHaveText("Audit Log");

    await page.getByTestId("open-command-palette").click();
    await page.getByTestId("command-palette-input").fill("no such page");
    await expect(page.getByTestId("command-palette")).toContainText("Nothing matches");
    await page.keyboard.press("Escape");
    await expect(page.getByTestId("command-palette")).toHaveCount(0);
    await expect(page.getByTestId("open-command-palette")).toBeFocused();
  });

  test("the signet opens the seal sheet, which leads to Keys and seal", async ({ page }) => {
    await openApp(page);
    await expect(page.getByTestId("context-seal")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });

    await page.getByTestId("context-signet").click();
    const sheet = page.getByTestId("seal-sheet");
    await expect(sheet).toBeVisible();
    await expect(sheet).toContainText("Unsealed: the data is readable.");
    await expect(page).toHaveURL(/seal=1/);
    await expect(page).not.toHaveURL(/sheet=/);

    await page.getByTestId("seal-sheet-manage").click();
    await expect(currentPage(page)).toHaveText("Seal Manager");
    await expect(page).not.toHaveURL(/seal=1/);
  });

  test("the signet on Users opens the seal sheet and never a user sheet", async ({ page }) => {
    await openApp(page);
    await expect(page.getByTestId("context-seal")).toContainText("Unsealed", { timeout: LOAD_TIMEOUT });
    await page.getByTestId("rail").getByRole("button", { name: "Users", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Users");

    await page.getByTestId("context-signet").click();
    await expect(page.getByTestId("seal-sheet")).toBeVisible();
    await expect(page.getByTestId("user-sheet")).toHaveCount(0);
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("a page's sheet does not carry to another page", async ({ page }) => {
    await openApp(page);
    await page.getByTestId("rail").getByRole("button", { name: "Users", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Users");
    await page.getByTestId("users-create").click();
    await expect(page.getByTestId("user-sheet")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(page).toHaveURL(/sheet=new/);

    await page.getByTestId("rail").getByRole("button", { name: "Roles", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Roles");
    await expect(page.getByTestId("user-sheet")).toHaveCount(0);
    await expect(page).not.toHaveURL(/sheet=/);

    await page.getByTestId("rail").getByRole("button", { name: "Users", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Users");
    await expect(page.getByTestId("user-sheet")).toHaveCount(0);
  });

  test("below 900px the rail is a drawer that closes after a navigation", async ({ page }) => {
    await page.setViewportSize({ width: 800, height: 900 });
    await page.goto("/");
    await expect(currentPage(page)).toHaveText("Home", { timeout: LOAD_TIMEOUT });
    const rail = page.getByTestId("rail");
    await expect(rail).not.toBeInViewport();

    await page.getByRole("button", { name: "Toggle sidebar" }).click();
    await expect(rail).toBeInViewport();
    await rail.getByRole("button", { name: "Users", exact: true }).click();
    await expect(currentPage(page)).toHaveText("Users");
    await expect(rail).not.toBeInViewport();

    await page.getByRole("button", { name: "Toggle sidebar" }).click();
    await expect(rail).toBeInViewport();
    await page.keyboard.press("Escape");
    await expect(rail).not.toBeInViewport();
  });
});
