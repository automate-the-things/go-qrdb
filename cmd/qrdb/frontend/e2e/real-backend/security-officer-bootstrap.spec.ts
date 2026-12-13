// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * security-officer-bootstrap.spec.ts
 *
 * Share-holder bootstrap against a real Shamir (3-of-5) daemon. qrdbd brings
 * its system barrier up only through the first-boot ceremony (POST
 * /v1/ceremony/initialize, what `qrdb init` sends), which names the officers
 * up front; /v1/barrier/shamir/initialize is refused (409,
 * docs/barrier-seal/api.md).
 *
 *   - Shamir initialization outside the ceremony is refused, and a ceremony
 *     naming no officers is refused.
 *   - Enrolment returns the CA-issued certificate and what was enrolled —
 *     never a share or a share index.
 *   - The holder list shows every holder the ceremony named, each with an
 *     envelope pending until it claims.
 *   - Initialization is share-free: the ceremony answers share_count and each
 *     holder's certificate, never a share.
 *   - Each holder claims its envelope exactly once (CLI); a second claim fails.
 *   - A claim without a client certificate is 401; with another holder's
 *     certificate it is 403.
 *   - A quorum of holders seals the barrier; a direct seal is refused.
 *
 * Holders claim and submit with the qrdb CLI (see fixtures/officer-bootstrap).
 */

import { test, expect } from "./fixtures/sealed-daemon.ts";
import { postCeremony } from "./fixtures/ceremony.ts";
import {
  newHolder,
  bootstrapShamirBarrier,
  initializeShamirByCeremony,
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

const SHARE_FIELDS = ["share", "shares", "share_bytes", "share_index", "envelope"];

test.describe("Share-holder bootstrap", () => {
  test("shamir/initialize is refused (409); a ceremony naming no officers is refused", async ({
    request,
    shamirDaemon,
  }) => {
    const direct = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/shamir/initialize`, {
      data: { threshold: 3, total_shares: 5 },
    });
    expect(direct.status()).toBe(409);
    expect(typeof ((await direct.json()) as Record<string, unknown>)["error"]).toBe("string");

    const resp = await postCeremony(request, shamirDaemon.adminUrl, { threshold: 3 });
    expect(resp.status()).toBeGreaterThanOrEqual(400);
    const body = (await resp.json()) as Record<string, unknown>;
    expect(typeof body["error"]).toBe("string");

    // Neither attempt brought the barrier up.
    const status = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/status`);
    expect(((await status.json()) as { sealed: boolean }).sealed).toBe(true);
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
    for (const field of SHARE_FIELDS) {
      expect(body[field]).toBeUndefined();
    }
  });

  test("the holder list shows every holder the ceremony named, each pending until it claims", async ({
    request,
    shamirDaemon,
  }) => {
    const holders = fiveHolders("list");
    await initializeShamirByCeremony(request, shamirDaemon.adminUrl, holders, 3);

    const after = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/officers`);
    expect(after.status()).toBe(200);
    const listed = ((await after.json()) as { officers: { username: string; share_pending: boolean }[] }).officers;
    expect(listed.map((o) => o.username).sort()).toEqual(holders.map((h) => h.username).sort());
    expect(listed.every((o) => o.share_pending)).toBe(true);

    mustClaim(shamirDaemon, holders[0]!);
    const claimed = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/officers`);
    const pending = ((await claimed.json()) as { officers: { username: string; share_pending: boolean }[] }).officers;
    expect(pending).toHaveLength(5);
    for (const o of pending) expect(o.share_pending).toBe(o.username !== holders[0]!.username);
  });

  test("initialization is share-free: share_count and each holder's certificate, never a share", async ({
    request,
    shamirDaemon,
  }) => {
    const holders = fiveHolders("init");
    const answer = await initializeShamirByCeremony(request, shamirDaemon.adminUrl, holders, 3);
    const body = answer as unknown as Record<string, unknown>;
    expect(answer.share_count).toBe(5);
    for (const field of SHARE_FIELDS) expect(body[field]).toBeUndefined();
    expect(answer.holders?.map((h) => h.username).sort()).toEqual(holders.map((h) => h.username).sort());
    for (const h of answer.holders ?? []) {
      expect(h.cert_pem).toContain("BEGIN CERTIFICATE");
      expect(Object.keys(h).every((k) => ["username", "role", "cert_pem"].includes(k))).toBe(true);
    }

    const status = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/status`);
    expect(await status.json()).toMatchObject({ sealed: false, strategy: "shamir", shamir_threshold: 3, shamir_total: 5 });
  });

  test("each holder claims exactly once; a second claim fails", async ({ request, shamirDaemon }) => {
    const { holders } = await bootstrapShamirBarrier(request, shamirDaemon, 5, 3);

    const again = claimEnvelope(shamirDaemon, holders[0]!);
    expect(again.status).not.toBe(0);
    expect(again.stderr + again.stdout).toMatch(/claimed|no pending/i);
  });

  test("a claim without a client certificate is 401", async ({ request, shamirDaemon }) => {
    const holders = fiveHolders("nocert");
    await initializeShamirByCeremony(request, shamirDaemon.adminUrl, holders, 3);

    const resp = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/officers/nocert-a/claim/begin`);
    expect(resp.status()).toBe(401);
  });

  test("a claim presenting another holder's certificate is 403", async ({ request, playwright, shamirDaemon }) => {
    const holders = fiveHolders("wrong");
    await initializeShamirByCeremony(request, shamirDaemon.adminUrl, holders, 3);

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
    const { holders } = await bootstrapShamirBarrier(request, shamirDaemon, 5, 3);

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
