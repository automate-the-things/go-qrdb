// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Cluster pages over the web (REST) transport, where the node answers state
 * hashes and join requests: the shard sheet shows only the selected shard's
 * hashes, and a join request is approved under an explicit node id.
 */

import type { Page, Route } from "@playwright/test";
import { defaultWebMockState, webTest as test, expect } from "./fixtures/web-mode-mock.ts";
import type { WebMockTopology } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 15_000;

const twoShards: WebMockTopology = {
  node_id: "web-mock-node-1",
  raft_address: "127.0.0.1:63001",
  shard_count: 2,
  shards: [
    {
      shard_id: 1,
      replica_id: 1,
      is_leader: true,
      leader_id: 1,
      nodes: { "1": "127.0.0.1:63001" },
    },
    {
      shard_id: 2,
      replica_id: 1,
      is_leader: true,
      leader_id: 1,
      nodes: { "1": "127.0.0.1:63001" },
    },
  ],
};

function hashesBody(shardId: number, appliedIndex: number, hash: string): string {
  return JSON.stringify({
    node_id: "web-mock-node-1",
    replicas: [
      {
        tenant_id: "",
        shard_id: shardId,
        replica_id: 1,
        applied_index: appliedIndex,
        records: 3,
        hash,
        error: "",
      },
    ],
  });
}

async function openTopology(page: Page): Promise<void> {
  await page.goto("/");
  await page.locator("aside").getByText("Topology").click();
  await expect(page.locator("main").getByTestId("topology-shard-row")).toHaveCount(2, {
    timeout: LOAD_TIMEOUT,
  });
}

async function selectSheet(page: Page, sheet: string): Promise<void> {
  await page.evaluate((s) => {
    const [path] = window.location.hash.split("?");
    window.location.hash = `${path}?sheet=${s}`;
  }, sheet);
}

test.describe("Topology shard sheet (web/REST transport)", () => {
  test.use({ webMockState: { ...defaultWebMockState, topology: twoShards } });

  test("a late answer for the shard left behind does not overwrite the selected shard", async ({
    page,
  }) => {
    let releaseA: () => void = () => {};
    const aHeld = new Promise<void>((resolve) => (releaseA = resolve));
    let aAsked = false;
    await page.route("**/admin/state-hashes**", async (route: Route) => {
      const shard = new URL(route.request().url()).searchParams.get("shard");
      if (shard === "1") {
        aAsked = true;
        await aHeld;
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: hashesBody(1, 11, "a".repeat(64)),
        });
        return;
      }
      await route.fulfill({
        status: 200,
        contentType: "application/json",
        body: hashesBody(2, 22, "b".repeat(64)),
      });
    });
    await openTopology(page);

    await selectSheet(page, "1");
    await expect.poll(() => aAsked, { timeout: LOAD_TIMEOUT }).toBe(true);
    await selectSheet(page, "2");
    const sheet = page.getByTestId("topology-sheet");
    await expect(sheet.getByRole("heading", { name: "Shard 2" })).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    const hashes = page.getByTestId("topology-sheet-hashes");
    await expect(hashes).toContainText("index 22", { timeout: LOAD_TIMEOUT });

    releaseA();
    // Give shard 1's answer time to arrive, then check it changed nothing.
    await page.waitForResponse((r) => r.url().includes("shard=1"));
    await expect(hashes).toContainText("index 22");
    await expect(hashes).toContainText("b".repeat(64));
    await expect(hashes).not.toContainText("a".repeat(64));
  });
});

test.describe("Join request approval (web/REST transport)", () => {
  test.use({ webMockState: { ...defaultWebMockState, topology: twoShards } });

  test("approve stays off until a node id is given, then sends it", async ({ page }) => {
    // The Cluster page also reads the node compaction policy: unset.
    await page.route("**/admin/node-compaction", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: "{}" }),
    );
    await page.route("**/v1/cluster/join-requests", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          requests: [
            {
              id: "jr-1",
              node_uri: "qrdb://node-4",
              submitted_at: "2026-11-30T00:00:00Z",
              expires_at: "2026-12-01T00:00:00Z",
            },
          ],
        }),
      }),
    );
    let approved: unknown = null;
    await page.route("**/v1/cluster/join-requests/approve", async (route) => {
      approved = route.request().postDataJSON();
      await route.fulfill({ status: 200, contentType: "application/json", body: "{}" });
    });
    await page.goto("/");
    await page.locator("aside").getByRole("button", { name: "Cluster", exact: true }).click();
    await page.getByTestId("cluster-join-request-row").first().click({ timeout: LOAD_TIMEOUT });

    const sheet = page.getByTestId("cluster-join-sheet");
    await expect(sheet.getByTestId("cluster-join-node-id-required")).toHaveText(
      "Enter the node id to approve this request.",
    );
    await expect(sheet.getByTestId("cluster-join-approve")).toBeDisabled();

    await sheet.getByTestId("cluster-join-node-id").fill("node-4");
    await expect(sheet.getByTestId("cluster-join-node-id-required")).toHaveCount(0);
    await sheet.getByTestId("cluster-join-approve").click();
    await expect
      .poll(() => JSON.stringify(approved), { timeout: LOAD_TIMEOUT })
      .toContain("node-4");
    await expect(sheet).toBeHidden({ timeout: LOAD_TIMEOUT });
  });
});
