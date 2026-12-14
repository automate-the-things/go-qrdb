// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * barrier-lifecycle.spec.ts
 *
 * End-to-end software-barrier (passphrase) seal/unseal lifecycle.
 *
 * The daemon is started with seal.enabled=true and an uninitialized barrier.
 * It enters a sealed-window mode: the /v1/barrier/* routes are available and
 * /health returns 503 {"error":"barrier sealed","code":"SEALED"} until the
 * operator runs the first-boot ceremony (`qrdb init`, POST
 * /v1/ceremony/initialize), which brings the system barrier up under the
 * request's secret. qrdbd refuses POST /v1/barrier/initialize
 * (docs/barrier-seal/api.md). After the ceremony the daemon resumes full
 * bootstrap (system tenant, roles, admin user) and /health returns 200.
 *
 * Covered flows:
 *   - /health returns 503 while sealed, 200 after the ceremony
 *   - GET /v1/barrier/status reflects initialization and seal state; a sealed
 *     node reports only sealed and initialized
 *   - POST /v1/barrier/initialize -> 409 (qrdbd's barrier comes up by the ceremony)
 *   - POST /v1/ceremony/initialize with the barrier secret -> 200
 *   - POST /v1/barrier/seal without the SO PIN -> 401, with it -> 204
 *   - POST /v1/barrier/unseal with wrong secret -> 403 (bad credential, not 500)
 *   - POST /v1/barrier/unseal with correct secret -> 204
 */

import {
  test,
  expect,
  ceremonyBody,
  ceremonyInitialize,
  CEREMONY_SO_PIN,
} from "./fixtures/sealed-daemon.ts";
import { b64, waitForHealthExported } from "./fixtures/daemon-helpers.ts";

test.describe("Barrier lifecycle (passphrase strategy)", () => {
  test("GET /v1/barrier/status returns sealed:true before initialization", async ({
    request,
    sealedDaemon,
  }) => {
    const resp = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(resp.status()).toBe(200);
    const body = await resp.json() as Record<string, unknown>;
    expect(body["sealed"]).toBe(true);
    // Pre-init: strategy is empty string, no initialized_at field
    expect(body["strategy"]).toBe("");
    expect(body["initialized_at"]).toBeUndefined();
  });

  test("/health returns 503 while sealed, 200 after init and bootstrap", async ({
    request,
    sealedDaemon,
  }) => {
    // 1) Before init: /health must be 503.
    const sealedHealth = await request.get(
      `${sealedDaemon.adminUrl}/health`,
    );
    expect(sealedHealth.status()).toBe(503);
    const sealedBody = await sealedHealth.json() as Record<string, unknown>;
    expect(sealedBody["error"]).toBe("barrier sealed");
    expect(sealedBody["code"]).toBe("SEALED");

    // 2) qrdbd refuses the barrier's own Initialize: its system barrier is
    //    brought up by the ceremony.
    const refused = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/initialize`,
      {
        data: { secret: b64("lifecycle-e2e-secret") },
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(refused.status()).toBe(409);

    // 3) Run the ceremony with the barrier secret.
    const initResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/ceremony/initialize`,
      {
        data: ceremonyBody("lifecycle-e2e-secret"),
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(initResp.status()).toBe(200);

    // 4) After init the daemon resumes bootstrap. /health eventually returns 200.
    await waitForHealthExported(sealedDaemon.adminUrl, 30_000);

    const readyHealth = await request.get(`${sealedDaemon.adminUrl}/health`);
    expect(readyHealth.status()).toBe(200);
    const readyBody = await readyHealth.json() as Record<string, unknown>;
    expect(readyBody["status"]).toBe("ok");
  });

  test("full seal/unseal cycle: init -> seal -> wrong-secret 403 -> correct-secret 204 -> unsealed", async ({
    request,
    sealedDaemon,
  }) => {
    const secret = "cycle-e2e-secret";

    // 1) Initialize: the ceremony brings the barrier up under secret.
    await ceremonyInitialize(request, sealedDaemon.adminUrl, secret);

    // 2) Status: unsealed, strategy=passphrase, has initialized_at.
    const statusAfterInit = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(statusAfterInit.status()).toBe(200);
    const afterInit = await statusAfterInit.json() as Record<string, unknown>;
    expect(afterInit["sealed"]).toBe(false);
    expect(afterInit["strategy"]).toBe("passphrase");
    expect(typeof afterInit["initialized_at"]).toBe("string");

    // 3) Seal. The ceremony provisioned an SO PIN, so seal carries it.
    const sealNoPin = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/seal`,
    );
    expect(sealNoPin.status()).toBe(401);
    const sealResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/seal`,
      {
        data: { so_pin: CEREMONY_SO_PIN },
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(sealResp.status()).toBe(204);

    // 4) Status: sealed again and initialized. A sealed node's status is
    //    those two facts only: no strategy or initialized_at.
    const statusAfterSeal = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(statusAfterSeal.status()).toBe(200);
    const afterSeal = await statusAfterSeal.json() as Record<string, unknown>;
    expect(afterSeal["sealed"]).toBe(true);
    expect(afterSeal["initialized"]).toBe(true);
    expect(afterSeal["strategy"]).toBe("");

    // 5) Unseal with wrong secret -> 403 Forbidden. A wrong passphrase is
    //    client-supplied bad credential material, not a server fault, so it
    //    must NOT surface as a 500. (Regression guard for the leaked-500 bug.)
    const wrongResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/unseal`,
      {
        data: { secret: b64("wrong-secret") },
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(wrongResp.status()).toBe(403);
    expect(wrongResp.status()).not.toBe(500);
    const wrongBody = await wrongResp.json() as Record<string, unknown>;
    expect(typeof wrongBody["error"]).toBe("string");

    // 6) Unseal with correct secret -> 204.
    const unsealResp = await request.post(
      `${sealedDaemon.adminUrl}/v1/barrier/unseal`,
      {
        data: { secret: b64(secret) },
        headers: { "Content-Type": "application/json" },
      },
    );
    expect(unsealResp.status()).toBe(204);
    await waitForHealthExported(sealedDaemon.adminUrl, 30_000);

    // 7) Status: unsealed.
    const statusAfterUnseal = await request.get(
      `${sealedDaemon.adminUrl}/v1/barrier/status`,
    );
    expect(statusAfterUnseal.status()).toBe(200);
    const afterUnseal = await statusAfterUnseal.json() as Record<string, unknown>;
    expect(afterUnseal["sealed"]).toBe(false);
    expect(afterUnseal["strategy"]).toBe("passphrase");
  });
});
