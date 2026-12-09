/**
 * Copyright 2026 Jeremy Hahn
 * SPDX-License-Identifier: Apache-2.0
 *
 * Cluster page (#/cluster), mocked tier: the members section (add, add
 * observer, promote, transfer leadership, remove, snapshot, drain), the joins
 * section (mint a join token, join requests, retire a join identity) and node
 * compaction. Every form and item opens in a sheet with its own ?sheet= link.
 */

import {
  test,
  expect,
  raftClusterState,
  injectError,
  clearError,
} from "./fixtures/wails-mock.ts";
import type { Page } from "@playwright/test";

const LOAD_TIMEOUT = 10_000;

/** Two replicas of shard 1, the first leading, as the Go binding returns them. */
const PEERS = {
  shards: [
    {
      shard_id: 1,
      leader_id: 1,
      peers: [
        { replica_id: 1, address: "10.0.0.1:63001", is_leader: true },
        { replica_id: 2, address: "10.0.0.2:63001", is_leader: false },
      ],
    },
  ],
};

async function seedPeers(page: Page): Promise<void> {
  await page.addInitScript((peers) => {
    (window as unknown as Record<string, unknown>).__QRDB_MOCK_PEERS__ = peers;
  }, PEERS);
}

/** Opens the Cluster page from the rail. */
async function navigateToCluster(page: Page): Promise<void> {
  await page.goto("/");
  await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator("aside").getByRole("button", { name: "Cluster", exact: true }).click();
  await expect(page.getByTestId("cluster-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

test.describe("Admin - Cluster", () => {
  test.use({ mockState: raftClusterState });

  test("an empty member list says how to start", async ({ page }) => {
    await navigateToCluster(page);
    await expect(page.getByTestId("cluster-members")).toContainText("No members yet", {
      timeout: LOAD_TIMEOUT,
    });
  });

  test("members list every replica with its role", async ({ page }) => {
    await seedPeers(page);
    await navigateToCluster(page);
    const members = page.getByTestId("cluster-members");
    await expect(members).toContainText("10.0.0.1:63001", { timeout: LOAD_TIMEOUT });
    await expect(members).toContainText("10.0.0.2:63001");
    await expect(members).toContainText("Leader");
    await expect(members).toContainText("Follower");
  });

  test("add member opens a sheet with its own link and adds the member", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-add-member").click();
    await expect(page).toHaveURL(/sheet=add-member/);
    const sheet = page.getByTestId("cluster-form-sheet");
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByLabel("Replica id").fill("3");
    await sheet.getByLabel("Raft address").fill("10.0.0.3:63001");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(page.getByText("Member 3 added to shard 1")).toBeVisible({ timeout: 5_000 });
    await expect(page).not.toHaveURL(/sheet=/);
  });

  test("add member without an address says what is missing", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-add-member").click();
    const sheet = page.getByTestId("cluster-form-sheet");
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByLabel("Replica id").fill("3");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(sheet).toContainText("the node's raft address");
  });

  test("add member error shows the node's message", async ({ page }) => {
    await navigateToCluster(page);
    await injectError(page, "AdminBinding.AddMember", "add member failed");
    await page.getByTestId("cluster-add-member").click();
    const sheet = page.getByTestId("cluster-form-sheet");
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByLabel("Replica id").fill("3");
    await sheet.getByLabel("Raft address").fill("10.0.0.3:63001");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(page.getByText("add member failed")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "AdminBinding.AddMember");
  });

  test("add observer opens its sheet and adds the observer", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-add-observer").click();
    await expect(page).toHaveURL(/sheet=add-observer/);
    const sheet = page.getByTestId("cluster-form-sheet");
    await expect(sheet.getByLabel("Identity")).toBeVisible();
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByLabel("Replica id").fill("4");
    await sheet.getByLabel("Raft address").fill("10.0.0.4:63001");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(page.getByText("Observer 4 added to shard 1")).toBeVisible({ timeout: 5_000 });
  });

  test("add observer error shows the node's message", async ({ page }) => {
    await navigateToCluster(page);
    await injectError(page, "AdminBinding.AddObserver", "add observer failed");
    await page.getByTestId("cluster-add-observer").click();
    const sheet = page.getByTestId("cluster-form-sheet");
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByLabel("Replica id").fill("4");
    await sheet.getByLabel("Raft address").fill("10.0.0.4:63001");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(page.getByText("add observer failed")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "AdminBinding.AddObserver");
  });

  test("request snapshot takes a shard id", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-snapshot").click();
    const sheet = page.getByTestId("cluster-form-sheet");
    await expect(sheet.getByLabel("Replica id")).toHaveCount(0);
    await sheet.getByLabel("Shard id").fill("1");
    await sheet.getByTestId("cluster-form-submit").click();
    await expect(page.getByText("Snapshot requested for shard 1")).toBeVisible({ timeout: 5_000 });
  });

  test("a member row opens its sheet; promote and remove act on it", async ({ page }) => {
    await seedPeers(page);
    await navigateToCluster(page);
    await page.getByTestId("cluster-members").getByText("10.0.0.2:63001").click();
    await expect(page).toHaveURL(/sheet=member-1-2/);
    const sheet = page.getByTestId("cluster-member-sheet");
    await expect(sheet).toContainText("Member 2 of shard 1");

    await sheet.getByTestId("cluster-member-promote").click();
    await expect(page.getByText("Member 2 promoted in shard 1")).toBeVisible({ timeout: 5_000 });

    await page.getByTestId("cluster-member-sheet").getByTestId("cluster-member-remove").click();
    const confirm = page.getByTestId("cluster-remove-confirm");
    await expect(confirm).toContainText("Remove member 2 from shard 1");
    await confirm.getByRole("button", { name: "Remove member" }).click();
    await expect(page.getByText("Member 2 removed from shard 1")).toBeVisible({ timeout: 5_000 });
  });

  test("the leader's sheet offers no leadership transfer", async ({ page }) => {
    await seedPeers(page);
    await navigateToCluster(page);
    await page.getByTestId("cluster-members").getByText("10.0.0.1:63001").click();
    const sheet = page.getByTestId("cluster-member-sheet");
    await expect(sheet.getByTestId("cluster-member-promote")).toBeVisible();
    await expect(sheet.getByTestId("cluster-member-transfer")).toHaveCount(0);
  });

  test("a follower's sheet transfers leadership to it", async ({ page }) => {
    await seedPeers(page);
    await navigateToCluster(page);
    await page.getByTestId("cluster-members").getByText("10.0.0.2:63001").click();
    const sheet = page.getByTestId("cluster-member-sheet");
    await expect(sheet).toContainText("Member 2 of shard 1");
    await sheet.getByTestId("cluster-member-transfer").click();
    await expect(page.getByText("Leadership of shard 1 transferred to member 2")).toBeVisible({
      timeout: 5_000,
    });
  });

  test("remove member error shows the node's message", async ({ page }) => {
    await seedPeers(page);
    await navigateToCluster(page);
    await injectError(page, "AdminBinding.RemoveMember", "remove member failed");
    await page.getByTestId("cluster-members").getByText("10.0.0.2:63001").click();
    await page.getByTestId("cluster-member-remove").click();
    await page.getByTestId("cluster-remove-confirm").getByRole("button", { name: "Remove member" }).click();
    await expect(page.getByText("remove member failed")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "AdminBinding.RemoveMember");
  });

  test("drain asks first; cancel leaves the node alone", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-drain").click();
    const confirm = page.getByTestId("cluster-drain-confirm");
    await expect(confirm).toContainText("hands off leadership");
    await confirm.getByRole("button", { name: "Cancel" }).click();
    await expect(confirm).toBeHidden();
    await expect(page.getByText("Node drained")).toHaveCount(0);
  });

  test("drain confirm drains the node", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-drain").click();
    await page.getByTestId("cluster-drain-confirm").getByRole("button", { name: "Drain node" }).click();
    await expect(page.getByText("Node drained")).toBeVisible({ timeout: 5_000 });
  });

  test("the desktop connection explains where join requests are reviewed", async ({ page }) => {
    await navigateToCluster(page);
    await expect(page.getByTestId("cluster-joins-note")).toContainText("cannot review join requests", {
      timeout: LOAD_TIMEOUT,
    });
  });

  test("retire join identity asks first and names the node", async ({ page }) => {
    await navigateToCluster(page);
    await page.getByTestId("cluster-retire-identity").click();
    await expect(page).toHaveURL(/sheet=retire-identity/);
    const sheet = page.getByTestId("cluster-retire-sheet");
    await sheet.getByTestId("cluster-retire-submit").click();
    await expect(sheet).toContainText("Enter the node id and the reason");
    await sheet.getByLabel("Node id").fill("node-5");
    await sheet.getByLabel("Reason").fill("decommissioned");
    await sheet.getByTestId("cluster-retire-submit").click();
    await expect(page.getByTestId("cluster-retire-confirm")).toContainText("Retire join identity node-5");
  });

  test("node compaction loads the unset policy as off", async ({ page }) => {
    await navigateToCluster(page);
    await expect(page.getByTestId("node-compaction-card").getByLabel("Node compaction mode")).toHaveValue("off", {
      timeout: LOAD_TIMEOUT,
    });
  });

  test("node compaction describes the node keyspace scope", async ({ page }) => {
    await navigateToCluster(page);
    await expect(page.getByTestId("node-compaction-card")).toContainText("node keyspace");
  });

  test("node compaction saves a revision policy and reloads it", async ({ page }) => {
    await navigateToCluster(page);
    const card = page.getByTestId("node-compaction-card");
    const mode = card.getByLabel("Node compaction mode");
    await expect(mode).toHaveValue("off", { timeout: LOAD_TIMEOUT });

    await mode.selectOption("revision");
    await card.getByLabel("Node retain revisions").fill("5");
    await card.getByRole("button", { name: "Save node compaction" }).click();
    await expect(page.getByText("Node compaction saved")).toBeVisible({ timeout: 5_000 });

    await page.locator("aside").getByRole("button", { name: "Home", exact: true }).first().click();
    await page.locator("aside").getByRole("button", { name: "Cluster", exact: true }).click();
    await expect(mode).toHaveValue("revision", { timeout: LOAD_TIMEOUT });
    await expect(card.getByLabel("Node retain revisions")).toHaveValue("5");

    await mode.selectOption("period");
    await card.getByLabel("Node retain period").fill("24h");
    await card.getByRole("button", { name: "Save node compaction" }).click();
    await expect(card.getByLabel("Node retain period")).toHaveValue("24h");
  });

  test("node compaction rejects a revision policy without a count", async ({ page }) => {
    await navigateToCluster(page);
    const card = page.getByTestId("node-compaction-card");
    await card.getByLabel("Node compaction mode").selectOption("revision");
    await card.getByRole("button", { name: "Save node compaction" }).click();
    await expect(card).toContainText("Enter how many revisions to keep");
  });

  test("node compaction load error shows the error state", async ({ page }) => {
    await page.goto("/");
    await expect(page.locator(".breadcrumbs").getByText("Home")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await injectError(page, "AdminBinding.NodeCompaction", "compaction unavailable");
    await page.locator("aside").getByRole("button", { name: "Cluster", exact: true }).click();
    await expect(page.getByTestId("node-compaction-error")).toContainText("compaction unavailable", {
      timeout: LOAD_TIMEOUT,
    });
    await clearError(page, "AdminBinding.NodeCompaction");
  });

  test("node compaction save error shows the node's message", async ({ page }) => {
    await navigateToCluster(page);
    const card = page.getByTestId("node-compaction-card");
    await expect(card.getByLabel("Node compaction mode")).toHaveValue("off", { timeout: LOAD_TIMEOUT });
    await injectError(page, "AdminBinding.SetNodeCompaction", "save refused");
    await card.getByLabel("Node compaction mode").selectOption("revision");
    await card.getByLabel("Node retain revisions").fill("3");
    await card.getByRole("button", { name: "Save node compaction" }).click();
    await expect(page.getByText("save refused")).toBeVisible({ timeout: 5_000 });
    await clearError(page, "AdminBinding.SetNodeCompaction");
  });

  test("desktop over a remote connection mints a join token", async ({ page }) => {
    await page.addInitScript(() => {
      (window as unknown as Record<string, unknown>).__QRDB_MOCK_REMOTE__ = true;
    });
    await navigateToCluster(page);
    const card = page.getByTestId("join-token-card");
    await expect(card.getByRole("button", { name: "Mint join token" })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(card.getByTestId("join-token-desktop-note")).toHaveCount(0);
    await card.getByLabel("Join node ID").fill("node-9");
    await card.getByRole("button", { name: "Mint join token" }).click();
    await expect(card.getByTestId("join-token-value")).toHaveText("mock-join-token-node-9", {
      timeout: LOAD_TIMEOUT,
    });
  });

  test("desktop over the embedded connection shows the join token note instead of the form", async ({ page }) => {
    await navigateToCluster(page);
    const card = page.getByTestId("join-token-card");
    await expect(card.getByTestId("join-token-desktop-note")).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(card.getByRole("button", { name: "Mint join token" })).toHaveCount(0);
  });
});
