// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * security-officer-bootstrap.spec.ts
 *
 * Share-holder bootstrap against a real Shamir (3-of-5) daemon:
 *
 *   - The system Shamir barrier comes up only through the first-boot
 *     ceremony: /v1/barrier/shamir/initialize is refused (409), and a
 *     ceremony that names no officers is refused.
 *   - Enrolment returns the CA-issued certificate and what was enrolled —
 *     never a share or a share index.
 *   - After the ceremony the holder list shows every officer it named, each
 *     with an envelope pending.
 *   - The ceremony is share-free: share_count and each officer's issued
 *     certificate, never a share.
 *   - Each holder claims its envelope exactly once (CLI); a second claim fails.
 *   - A claim without a client certificate is 401; with another holder's
 *     certificate it is 403.
 *   - A quorum of holders seals the barrier; a direct seal is refused.
 *
 * Holders claim and submit with the qrdb CLI (see fixtures/officer-bootstrap).
 */

import { test, expect } from "./fixtures/sealed-daemon.ts";
import { postCeremonyInitialize } from "./fixtures/ceremony.ts";
import {
  newHolder,
  ceremonyHolders,
  bootstrapShamirBarrier,
  claimEnvelope,
  mustClaim,
  holderContext,
  quorum,
  waitForSealed,
  type Holder,
} from "./fixtures/officer-bootstrap.ts";

function fiveHolders(prefix: string): Holder[] {
  return ["a", "b", "c", "d", "e"].map((s, i) => newHolder(`${prefix}-${s}`, i === 0 ? "so" : "custodian"));
}

test.describe("Share-holder bootstrap", () => {
  test("the system Shamir barrier comes up only through the ceremony, which needs officers", async ({
    request,
    shamirDaemon,
  }) => {
    const direct = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/shamir/initialize`, {
      data: { threshold: 3, total_shares: 5 },
    });
    expect(direct.status()).toBe(409);
    expect(String(((await direct.json()) as Record<string, unknown>)["error"])).toContain("qrdb init");

    const resp = await postCeremonyInitialize(shamirDaemon.adminUrl, { threshold: 3 });
    expect(resp.status).toBe(400);
    expect(String((resp.json as Record<string, unknown>)["error"])).toMatch(/officer/);
  });

  test("enrolment returns the issued certificate and what was enrolled, never a share", async ({
    request,
    shamirDaemon,
  }) => {
    const holder = newHolder("enrol-alice", "custodian");
    const resp = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/officers`, {
      data: { username: holder.username, role: holder.role, csr_pem: holder.csrPem },
    });
    expect(resp.status()).toBe(200);
    const body = (await resp.json()) as Record<string, unknown>;
    expect(String(body["cert_pem"])).toContain("BEGIN CERTIFICATE");
    expect(body["role"]).toBe("custodian");
    expect(body["factors"]).toContain("mtls");
    for (const field of ["share", "shares", "share_bytes", "share_index", "envelope"]) {
      expect(body[field]).toBeUndefined();
    }
  });

  test("after the ceremony the holder list shows every officer, each with an envelope pending", async ({
    request,
    shamirDaemon,
  }) => {
    const holders = fiveHolders("list");
    await ceremonyHolders(shamirDaemon, holders, 3);

    const after = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/officers`);
    expect(after.status()).toBe(200);
    const listed = ((await after.json()) as { officers: { username: string; share_pending: boolean }[] }).officers;
    expect(listed.map((o) => o.username).sort()).toEqual(holders.map((h) => h.username).sort());
    expect(listed.every((o) => o.share_pending)).toBe(true);
  });

  test("the ceremony is share-free: share_count and each officer's certificate, never a share", async ({
    shamirDaemon,
  }) => {
    const holders = fiveHolders("init");
    const { response } = await ceremonyHolders(shamirDaemon, holders, 3);
    expect(response.state).toBe("enrolling");
    expect(response.share_count).toBe(5);
    expect(response.holders).toHaveLength(5);
    for (const h of response.holders ?? []) {
      expect(Object.keys(h).sort()).toEqual(["cert_pem", "role", "username"]);
      expect(h.cert_pem).toContain("BEGIN CERTIFICATE");
    }
    const body = response as unknown as Record<string, unknown>;
    for (const field of ["share", "shares", "share_bytes", "share_index", "envelope", "envelopes"]) {
      expect(body[field]).toBeUndefined();
    }
  });

  test("each holder claims exactly once; a second claim fails", async ({ request, shamirDaemon }) => {
    const { holders } = await bootstrapShamirBarrier(shamirDaemon, 5, 3);

    const again = claimEnvelope(shamirDaemon, holders[0]!);
    expect(again.status).not.toBe(0);
    expect(again.stderr + again.stdout).toMatch(/claimed|no pending/i);
  });

  test("a claim without a client certificate is 401", async ({ request, shamirDaemon }) => {
    const holders = fiveHolders("nocert");
    await ceremonyHolders(shamirDaemon, holders, 3);

    const resp = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/officers/nocert-a/claim/begin`);
    expect(resp.status()).toBe(401);
  });

  test("a claim presenting another holder's certificate is 403", async ({ playwright, shamirDaemon }) => {
    const holders = fiveHolders("wrong");
    await ceremonyHolders(shamirDaemon, holders, 3);

    // wrong-b's certificate, claiming wrong-a's envelope.
    const ctx = await holderContext(playwright.request, shamirDaemon.adminUrl, holders[1]!);
    try {
      const resp = await ctx.post(`${shamirDaemon.adminUrl}/v1/barrier/officers/wrong-a/claim/begin`);
      expect(resp.status()).toBe(403);
    } finally {
      await ctx.dispose();
    }
    // The rightful holder still claims.
    mustClaim(shamirDaemon, holders[0]!);
  });

  test("a quorum of holders seals the barrier, and a direct seal is refused", async ({ request, shamirDaemon }) => {
    const { holders } = await bootstrapShamirBarrier(shamirDaemon, 5, 3);

    const direct = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/seal`);
    expect(direct.status()).toBeGreaterThanOrEqual(400);
    await waitForSealed(request, shamirDaemon.adminUrl, false);

    const first = quorum(shamirDaemon, holders, 2, "seal");
    expect(first).toMatchObject({ op: "seal", required: 3, submitted: 2, complete: false });
    const last = quorum(shamirDaemon, holders.slice(2), 1, "seal");
    expect(last.complete).toBe(true);
    await waitForSealed(request, shamirDaemon.adminUrl, true);
  });
});



