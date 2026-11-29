// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import {
  test,
  expect,
  secondLaunchEmbeddedState,
  injectError,
  clearError,
  holdCall,
  releaseCall,
} from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 10_000;

/** Mock state with raft server mode so the Rebalance nav item is visible. */
const rebalanceState = {
  ...secondLaunchEmbeddedState,
  serverMode: "raft" as const,
};

/** Navigate to the Rebalance page. */
async function navigateToRebalance(page: import("@playwright/test").Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByText("Rebalance", { exact: true }).click();
  await expect(page.getByTestId("rebalance-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

async function generatePlan(page: import("@playwright/test").Page): Promise<void> {
  await page.getByRole("button", { name: "Generate plan" }).click();
  await expect(page.getByText(/Plan generated: 1 move/)).toBeVisible({ timeout: 5_000 });
}

test.describe("Rebalance page", () => {
  test.use({ mockState: rebalanceState });

  test("loads and displays the imbalance report", async ({ page }) => {
    await navigateToRebalance(page);

    await expect(page.getByText("Imbalance score")).toBeVisible();
    await expect(page.getByTestId("rebalance-score")).toHaveText("0.420");
    await expect(page.getByTestId("rebalance-node").getByText("node-1")).toBeVisible();
    await expect(page.getByTestId("rebalance-node").getByText("node-2")).toBeVisible();
  });

  test("shows the hotspots when there are any", async ({ page }) => {
    await navigateToRebalance(page);

    await expect(page.getByTestId("rebalance-hotspots")).toContainText("Hotspots: 127.0.0.1:9002");
  });

  test("generate plan shows the moves and the execute button", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await expect(page.getByTestId("rebalance-plan-summary")).toContainText("1 move(s)");
    await expect(page.getByRole("button", { name: "Execute plan" })).toBeVisible();
  });

  test("a target balance above 1 is refused before any call", async ({ page }) => {
    await navigateToRebalance(page);

    await page.getByLabel("Target balance").fill("2");
    await page.getByRole("button", { name: "Generate plan" }).click();
    await expect(page.getByText("Enter at least 1 move, and a target balance from 0 to 1.")).toBeVisible();
    await expect(page.getByTestId("rebalance-plan-summary")).toHaveCount(0);
  });

  test("execute plan shows the result", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await page.getByRole("button", { name: "Execute plan" }).click();
    const confirm = page.getByTestId("rebalance-execute-confirm");
    await expect(confirm.getByRole("heading", { name: "Execute plan" })).toBeVisible();
    await confirm.getByRole("button", { name: "Execute plan" }).click();

    await expect(page.getByText(/Plan executed: /)).toBeVisible({ timeout: 5_000 });
    await expect(page.getByTestId("rebalance-result")).toContainText("Moves completed");
  });

  test("cancelling the execute confirm does not execute the plan", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await page.getByRole("button", { name: "Execute plan" }).click();
    const confirm = page.getByTestId("rebalance-execute-confirm");
    await confirm.getByRole("button", { name: "Cancel" }).click();

    await expect(page.getByTestId("rebalance-result")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Execute plan" })).toBeVisible();
  });

  test("a report error shows the error toast", async ({ page }) => {
    await navigateToRebalance(page);

    await injectError(page, "RebalanceBinding.GetImbalanceReport", "rebalance report unavailable");
    await page.getByRole("button", { name: "Refresh report" }).click();
    await expect(page.getByText("rebalance report unavailable.")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "RebalanceBinding.GetImbalanceReport");
  });

  test("a plan error shows the error toast", async ({ page }) => {
    await navigateToRebalance(page);

    await injectError(page, "RebalanceBinding.CreatePlan", "rebalance plan failed: quorum unavailable");
    await page.getByRole("button", { name: "Generate plan" }).click();
    await expect(page.getByText("rebalance plan failed: quorum unavailable.")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "RebalanceBinding.CreatePlan");
  });

  test("clicking a move opens the shard statistics sheet with every field", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await page.getByTestId("rebalance-move").getByRole("row", { name: /node-2\s+node-1/ }).click();
    const sheet = page.getByTestId("shard-stats-panel");
    await expect(sheet.getByRole("heading", { name: "Shard 1 statistics" })).toBeVisible({ timeout: 5_000 });
    await expect(page).toHaveURL(/sheet=shard-stats-1/);
    const fields = sheet.getByTestId("shard-stats-fields");
    await expect(fields).toContainText("Keys1000");
    await expect(fields).toContainText("1.0 MB (1048576 bytes)");
    await expect(fields).toContainText("Leader replica1");
    await expect(fields).toContainText("Replicas3");

    await page.getByTestId("shard-stats-panel-close").click();
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("the shard id field opens the statistics sheet and validates", async ({ page }) => {
    await navigateToRebalance(page);

    await page.getByRole("button", { name: "Show shard statistics" }).click();
    await expect(page.getByText("Enter a shard id, 1 or more.")).toBeVisible();

    await page.getByLabel("Shard id").fill("1");
    await page.getByRole("button", { name: "Show shard statistics" }).click();
    await expect(page.getByTestId("shard-stats-fields")).toContainText("Keys1000", { timeout: 5_000 });
  });

  test("a shard statistics error shows in the sheet", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await injectError(page, "RebalanceBinding.GetShardStats", "shard 1 not found");
    await page.getByTestId("rebalance-move").getByRole("row", { name: /node-2\s+node-1/ }).click();
    await expect(page.getByTestId("shard-stats-error")).toContainText("shard 1 not found", { timeout: 5_000 });
    await clearError(page, "RebalanceBinding.GetShardStats");
  });

  test("a response that settles after the sheet closes changes nothing", async ({ page }) => {
    await navigateToRebalance(page);
    await generatePlan(page);

    await holdCall(page, "RebalanceBinding.GetShardStats");
    await page.getByTestId("rebalance-move").getByRole("row", { name: /node-2\s+node-1/ }).click();
    await expect(page.getByTestId("shard-stats-loading")).toBeVisible({ timeout: 5_000 });
    await page.getByTestId("shard-stats-panel-close").click();
    await expect(page).not.toHaveURL(/sheet=/);

    expect(await releaseCall(page, "RebalanceBinding.GetShardStats")).toBe(1);
    await expect(page.getByTestId("shard-stats-fields")).toHaveCount(0);

    await page.getByLabel("Shard id").fill("1");
    await page.getByRole("button", { name: "Show shard statistics" }).click();
    await expect(page.getByTestId("shard-stats-fields")).toContainText("Keys1000", { timeout: 5_000 });
  });
});
