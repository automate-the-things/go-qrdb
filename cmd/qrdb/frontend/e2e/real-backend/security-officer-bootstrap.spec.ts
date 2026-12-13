// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * security-officer-bootstrap.spec.ts
 *
 * Share-holder bootstrap against a real Shamir (3-of-5) daemon:
 *
 *   - Shamir initialization with no holders enrolled is refused.
 *   - Enrolment returns the CA-issued certificate and what was enrolled —
 *     never a share or a share index.
 *   - The holder list shows every enrolled holder; after initialization each
 *     has an envelope pending.
 *   - Initialization (`qrdb init`, go-qrdb#548) is share-free: share_count
 *     and each holder's certificate, never a share.
 *   - Each holder claims its envelope exactly once (CLI); a second claim fails.
 *   - A claim without a client certificate is 401; with another holder's
 *     certificate it is 403.
 *   - A quorum of holders seals the barrier; a direct seal is refused.
 *
 * Holders claim and submit with the qrdb CLI (see fixtures/officer-bootstrap).
 */

import type { APIResponse } from "@playwright/test";
import { test, expect } from "./fixtures/sealed-daemon.ts";
import {
  newHolder,
  initSystem,
  bootstrapShamirBarrier,
  claimEnvelope,
  mustClaim,
  holderContext,
  quorum,
  waitForSealed,
  DEFAULT_SO_PIN,
  DEFAULT_USER_PIN,
  type Holder,
} from "./fixtures/officer-bootstrap.ts";
import { waitForHealthExported } from "./fixtures/daemon-helpers.ts";

function fiveHolders(prefix: string): Holder[] {
  return ["a", "b", "c", "d", "e"].map((s, i) => newHolder(`${prefix}-${s}`, i === 0 ? "so" : "custodian"));
}

test.describe("Share-holder bootstrap", () => {
  test("shamir initialization with no holders enrolled is refused", async ({ request, shamirDaemon }) => {
    // `qrdb init` is the system bootstrap (go-qrdb#548); M-of-N with no
    // holder named is refused by the ceremony's own validation.
    await expect(initSystem(shamirDaemon, { strategy: "shamir", shares: 5, threshold: 3 })).rejects.toThrow(
      /at least one officer/,
    );
    // The barrier stays sealed and uninitialized.
    const status = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/status`);
    expect(((await status.json()) as Record<string, unknown>)["sealed"]).toBe(true);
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

  test("the holder list shows every holder, each with an envelope pending after initialization", async ({
    request,
    shamirDaemon,
  }) => {
    // `qrdb init` enrols the holders from their CSRs and splits the unseal
    // key to them in one call (go-qrdb#548); nothing is listed before it.
    const holders = fiveHolders("list");
    await initSystem(shamirDaemon, { strategy: "shamir", holders, threshold: 3 });

    const after = await request.get(`${shamirDaemon.adminUrl}/v1/barrier/officers`);
    expect(after.status()).toBe(200);
    const listed = ((await after.json()) as { officers: { username: string; share_pending: boolean }[] }).officers;
    expect(listed.map((o) => o.username).sort()).toEqual(holders.map((h) => h.username).sort());
    expect(listed.every((o) => o.share_pending)).toBe(true);
  });

  test("initialization is share-free: share_count and each holder's certificate, never a share", async ({
    request,
    shamirDaemon,
  }) => {
    // The server's own answer to POST /v1/ceremony/initialize -- not the
    // CLI's rendering of it, which could drop a field the wire carries --
    // reports the share count and, per holder, only who it is and its
    // certificate (transport.CeremonyInitializeResponse): never a share, a
    // share index or an envelope. The answer carries the generated admin
    // key, so only field names are ever asserted on or reported.
    const holders = fiveHolders("init");
    const body = {
      so_pin: DEFAULT_SO_PIN,
      user_pin: DEFAULT_USER_PIN,
      admin_generate: true,
      credential_seal_strategy: "shamir",
      threshold: 3,
      officers: holders.map((h) => ({ username: h.username, role: h.role, csr_pem: h.csrPem })),
    };
    const url = `${shamirDaemon.adminUrl}/v1/ceremony/initialize`;
    // The sealed-window listener is up, but only a refused connection is
    // retried: initialization is not idempotent.
    const post = async (attempt: number): Promise<APIResponse> => {
      try {
        return await request.post(url, { data: body });
      } catch (err) {
        if (attempt >= 20 || !/ECONNREFUSED/.test(String(err))) throw err;
        await new Promise((r) => setTimeout(r, 250));
        return post(attempt + 1);
      }
    };
    const resp = await post(0);
    expect(resp.status(), "POST /v1/ceremony/initialize status").toBe(200);
    let raw: Record<string, unknown>;
    try {
      raw = JSON.parse(await resp.text()) as Record<string, unknown>;
    } catch {
      // A SyntaxError quotes the text it could not parse; report none of it.
      throw new Error("POST /v1/ceremony/initialize: the answer is not JSON");
    }
    const shareish = (key: string): boolean => /share|envelope/i.test(key) && key !== "share_count";

    expect(raw["share_count"]).toBe(5);
    expect(Object.keys(raw).filter(shareish), "share or envelope fields in the init answer").toEqual([]);
    const issued = raw["holders"];
    expect(Array.isArray(issued), "holders is an array").toBe(true);
    expect((issued as unknown[]).length).toBe(5);
    for (const [i, h] of (issued as Record<string, unknown>[]).entries()) {
      expect(Object.keys(h).sort(), `field names of holder ${i}`).toEqual(["cert_pem", "role", "username"]);
    }
    // Init swaps the sealed-window listener for the full server; let the
    // swap finish before the fixture tears the daemon down.
    await waitForHealthExported(shamirDaemon.adminUrl, 60_000);
  });

  test("each holder claims exactly once; a second claim fails", async ({ request, shamirDaemon }) => {
    const { holders } = await bootstrapShamirBarrier(request, shamirDaemon, 5, 3);

    const again = claimEnvelope(shamirDaemon, holders[0]!);
    expect(again.status).not.toBe(0);
    expect(again.stderr + again.stdout).toMatch(/claimed|no pending/i);
  });

  test("a claim without a client certificate is 401", async ({ request, shamirDaemon }) => {
    const holders = fiveHolders("nocert");
    await initSystem(shamirDaemon, { strategy: "shamir", holders, threshold: 3 });

    const resp = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/officers/nocert-a/claim/begin`);
    expect(resp.status()).toBe(401);
  });

  test("a claim presenting another holder's certificate is 403", async ({ playwright, shamirDaemon }) => {
    const holders = fiveHolders("wrong");
    await initSystem(shamirDaemon, { strategy: "shamir", holders, threshold: 3 });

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

    // The direct seal carries the right SO PIN, so its refusal is the
    // missing quorum (pkg/service/barrier_service.go BarrierSeal returns
    // seal.ErrShamirBarrierRequiresQuorum on a Shamir barrier), not the PIN.
    const direct = await request.post(`${shamirDaemon.adminUrl}/v1/barrier/seal`, {
      data: { so_pin: DEFAULT_SO_PIN },
    });
    const directText = await direct.text();
    expect(direct.status(), directText).toBeGreaterThanOrEqual(400);
    expect(directText).toContain("requires a seal quorum");
    await waitForSealed(request, shamirDaemon.adminUrl, false);

    const first = quorum(shamirDaemon, holders, 2, "seal");
    expect(first).toMatchObject({ op: "seal", required: 3, submitted: 2, complete: false });
    const last = quorum(shamirDaemon, holders.slice(2), 1, "seal");
    expect(last.complete).toBe(true);
    await waitForSealed(request, shamirDaemon.adminUrl, true);
  });
});
