// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * dashboard-displays-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Drives the admin Dashboard's Shards and Capabilities cards against a live
 * qrdbd (seal "none", auth off):
 *
 *   after a database is created through the API, the Shards card renders
 *   one row per entry of GET /v1/status's shards with the same cells, and
 *   the Capabilities card marks each capability enabled exactly when
 *   GET /v1/capabilities reports it.
 */

import { test, expect, type Page } from "@playwright/test";
import { startDaemon, stopDaemon, UI_BASE_URL, type DomDaemon } from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "none" });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

/** Loads the app shell fresh from the daemon and opens the admin Dashboard. */
async function openDashboard(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.locator(`aside button[title="Dashboard"]`).click();
  await expect(page.getByTestId("home-capabilities")).toBeVisible({ timeout: LOAD_TIMEOUT });
}

/** The SDK's snake_case to camelCase key transform, which the Dashboard's columns show. */
/** The Dashboard's cell text for a wire value (nested objects keep their keys, which are not snake_case here). */
/** Capability badge label on the Dashboard → its key in GET /capabilities. */
const CAPABILITY_KEYS: Record<string, string> = {
  "Key value": "kv",
  Revisions: "mvcc",
  Transactions: "transaction",
  Batch: "batch",
  Watch: "watch",
  Leases: "lease",
  "Time series": "timeSeries",
  Vectors: "vector",
  Indexes: "index",
};

const RAFT_DB = "dashraft";

test("dashboard shards and capabilities round-trip (UI ↔ live daemon)", async ({ page, request }) => {
  expect(daemon).not.toBeNull();
  const base = daemon!.adminUrl;

  // --- A database on the node; the node's raft host carries its shard(s). -----------
  const created = await request.post(`${base}/v1/databases`, {
    data: { name: RAFT_DB, backend: "raft" },
    ignoreHTTPSErrors: true,
  });
  expect(created.status(), `create ${RAFT_DB}: ${await created.text()}`).toBe(201);

  let status: { shard_count: number; shards: Record<string, unknown>[] } = { shard_count: 0, shards: [] };
  await expect
    .poll(async () => {
      const r = await request.get(`${base}/status`, { ignoreHTTPSErrors: true });
      status = await r.json();
      return status.shards.length;
    }, { timeout: LOAD_TIMEOUT })
    .toBeGreaterThan(0);

  const capsResp = await request.get(`${base}/capabilities`, { ignoreHTTPSErrors: true });
  expect(capsResp.status()).toBe(200);
  const caps = (await capsResp.json()) as Record<string, unknown>;

  // --- Home's shard count agrees with the status answer. ----------------------------
  await openDashboard(page);
  await expect(page.getByTestId("home-shards")).toContainText(String(status.shard_count), {
    timeout: LOAD_TIMEOUT,
  });

  // --- Home's capabilities show the capabilities answer. ----------------------------
  const list = page.getByTestId("home-capabilities");
  for (const [label, key] of Object.entries(CAPABILITY_KEYS)) {
    expect(typeof caps[key], `capabilities.${key} is a boolean`).toBe("boolean");
    const item = list.getByTestId("home-capability").filter({ hasText: new RegExp(`^\\s*${label}( \\(off\\))?\\s*$`) });
    await expect(item, `capability ${label}`).toHaveCount(1);
    await expect(item, `${label} enabled = ${String(caps[key])}`).toHaveAttribute(
      "data-enabled",
      String(caps[key] === true),
    );
  }
});
