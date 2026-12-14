// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * seal-restart-persistence.spec.ts
 *
 * Validates that barrier-encrypted data persists across a daemon restart.
 *
 * Flow:
 *   1. Bring the passphrase barrier up with the first-boot ceremony (qrdbd
 *      refuses POST /v1/barrier/initialize); the daemon leaves the sealed
 *      window for the full boot
 *   2. Write a KV entry while unsealed
 *   3. Seal the barrier (with the SO PIN the ceremony provisioned)
 *   4. Restart the daemon (daemon comes back SEALED — serves /v1/barrier/status 200,
 *      /health 503)
 *   5. Unseal with the same secret
 *   6. Read the KV entry — value must match (proves data persisted and the
 *      barrier-encrypted storage was correctly re-opened)
 *
 * The restart() helper in SealedDaemonInfo uses waitForSealedWindow so it
 * resolves as soon as the sealed-window listener is ready, not /health 200.
 */

import { test, expect } from "./fixtures/sealed-daemon.ts";
import { b64, waitForHealthExported } from "./fixtures/daemon-helpers.ts";
import { CEREMONY_SO_PIN, ceremonyInitialize } from "./fixtures/ceremony.ts";

function kvKey(label: string): string {
  return `seal-persist-${label}-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
}

test.describe("Seal + restart persistence", () => {
  test("KV data written before seal is readable after restart + unseal", async ({
    request,
    sealedDaemon,
  }) => {
    const secret = "restart-persist-secret";
    const key = kvKey("main");
    const value = "barrier-encrypted-value";

    // 1) Bring the barrier up with the first-boot ceremony.
    const init = await ceremonyInitialize(request, sealedDaemon.adminUrl, { secret });
    expect(init.status).toBe(200);
    await waitForHealthExported(sealedDaemon.adminUrl, 30_000);

    // 2) Write KV entry.
    const putResp = await request.put(
      `${sealedDaemon.adminUrl}/kv/${encodeURIComponent(key)}`,
      {
        data: value,
        headers: { "Content-Type": "text/plain" },
      },
    );
    expect(putResp.ok()).toBe(true);

    // Confirm write.
    const readBeforeSeal = await request.get(
      `${sealedDaemon.adminUrl}/kv/${encodeURIComponent(key)}`,
    );
    expect(readBeforeSeal.ok()).toBe(true);
    expect(await readBeforeSeal.text()).toBe(value);

    // 3) Seal.
    const sealResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/seal`,
      { data: { so_pin: CEREMONY_SO_PIN } },
    );
    expect(sealResp.status()).toBe(204);

    // 4) Restart — daemon comes back in sealed-window mode.
    // sealedDaemon.restart() internally uses waitForSealedWindow so it
    // resolves when /v1/barrier/status returns {sealed:true}.
    await sealedDaemon.restart();

    // Confirm sealed after restart.
    const sealedStatus = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(sealedStatus.status()).toBe(200);
    const sealedBody = await sealedStatus.json() as Record<string, unknown>;
    expect(sealedBody["sealed"]).toBe(true);

    // 5) Unseal.
    const unsealResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/unseal`,
      {
        data: { secret: b64(secret) },
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(unsealResp.status()).toBe(204);
    await waitForHealthExported(sealedDaemon.adminUrl, 30_000);

    // 6) Read KV — value must be the same as before restart.
    const readAfterUnseal = await request.get(
      `${sealedDaemon.adminUrl}/kv/${encodeURIComponent(key)}`,
    );
    expect(readAfterUnseal.ok()).toBe(true);
    expect(await readAfterUnseal.text()).toBe(value);
  });

  test("daemon comes back sealed after restart: /health 503, barrier status sealed:true", async ({
    request,
    sealedDaemon,
  }) => {
    const secret = "restart-sealed-verify-secret";

    // Bring the barrier up with the ceremony and wait for full health.
    const init = await ceremonyInitialize(request, sealedDaemon.adminUrl, { secret });
    expect(init.status).toBe(200);
    await waitForHealthExported(sealedDaemon.adminUrl, 30_000);

    // Seal.
    const sealResp = await request.post(`${sealedDaemon.adminUrl}/v1/barrier/seal`, {
      data: { so_pin: CEREMONY_SO_PIN },
    });
    expect(sealResp.status()).toBe(204);

    // Restart.
    await sealedDaemon.restart();

    // /health must be 503 while sealed.
    const health = await request.get(`${sealedDaemon.adminUrl}/health`);
    expect(health.status()).toBe(503);
    const healthBody = await health.json() as Record<string, unknown>;
    expect(healthBody["error"]).toBe("barrier sealed");

    // /v1/barrier/status must report sealed:true and initialized:true. A
    // sealed node's status is those two facts only: the strategy and
    // initialized_at are empty so it carries no secret
    // (docs/barrier-seal/api.md, "A sealed node's BarrierStatus").
    const statusResp = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(statusResp.status()).toBe(200);
    const status = await statusResp.json() as Record<string, unknown>;
    expect(status["sealed"]).toBe(true);
    expect(status["initialized"]).toBe(true);
    expect(status["initialized_at"]).toBeUndefined();
  });
});
