// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * ceremony.ts
 *
 * Brings a real qrdbd's system barrier up the only way qrdbd allows: the
 * first-boot ceremony, POST /v1/ceremony/initialize (what `qrdb init` sends).
 * qrdbd refuses POST /v1/barrier/initialize and /v1/barrier/shamir/initialize
 * (docs/barrier-seal/api.md, "qrdbd refuses Initialize and Initialize
 * Shamir"), so a sealed-daemon spec never calls them.
 *
 * One call provisions the SO and user PINs, issues the bootstrap admin
 * credential (the generate path, dev/test only), and initializes and unseals
 * the system barrier: a passphrase barrier with `secret`, a Shamir barrier by
 * splitting its key to the officers named in the request
 * (docs/firstboot/api.md). Once an SO PIN is provisioned, a passphrase seal
 * carries it (`so_pin`, docs/barrier-seal/api.md "Seal carries the SO PIN").
 */

import type { APIRequestContext, APIResponse } from "playwright-core";
import { writeFileSync } from "fs";
import { b64, waitForHealthExported } from "./daemon-helpers.ts";
import { newHolder, type Holder } from "./officer-bootstrap.ts";

/** The SO PIN every ceremony in this tier provisions unless a spec names its own. */
export const CEREMONY_SO_PIN = "so-pin-real-e2e";

/** The user PIN every ceremony in this tier provisions. */
export const CEREMONY_USER_PIN = "user-pin-real-e2e";

/** What a ceremony brings up. */
export interface CeremonyOptions {
  /** The passphrase barrier's secret (plain text; sent base64). Omit for Shamir. */
  secret?: string;
  /** The SO PIN to provision; CEREMONY_SO_PIN when omitted. */
  soPin?: string;
  /** Shamir threshold; with 2 or more the officers hold the unseal key's shares. */
  threshold?: number;
  /** The share holders the ceremony enrols, in order. */
  officers?: Holder[];
}

/** The bootstrap admin the ceremony generated. */
export interface SystemAdmin {
  certPem: string;
  keyPem: string;
}

/** A completed ceremony. */
export interface Ceremony {
  /** The decoded response body. */
  body: Record<string, unknown>;
  /** The generated system admin credential. */
  admin: SystemAdmin;
  /** The SO PIN the ceremony provisioned. */
  soPin: string;
}

/** ceremonyBody is the request body for opts. */
export function ceremonyBody(opts: CeremonyOptions = {}): Record<string, unknown> {
  const body: Record<string, unknown> = {
    so_pin: opts.soPin ?? CEREMONY_SO_PIN,
    user_pin: CEREMONY_USER_PIN,
    admin_generate: true,
  };
  if (opts.secret !== undefined) body["secret"] = b64(opts.secret);
  if (opts.threshold !== undefined) body["threshold"] = opts.threshold;
  if (opts.officers !== undefined) {
    body["officers"] = opts.officers.map((h) => ({ username: h.username, role: h.role, csr_pem: h.csrPem }));
  }
  return body;
}

/** postCeremony sends the ceremony and returns the raw answer. */
export async function postCeremony(
  request: APIRequestContext,
  adminUrl: string,
  opts: CeremonyOptions = {},
): Promise<APIResponse> {
  return request.post(`${adminUrl}/v1/ceremony/initialize`, { data: ceremonyBody(opts) });
}

/**
 * ceremonyInitialize runs the ceremony, writes each officer's issued
 * certificate to its certPath, and waits until the daemon has swapped the
 * sealed-window listener for the full server (/health 200). It fails the
 * test on any non-2xx answer.
 */
export async function ceremonyInitialize(
  request: APIRequestContext,
  adminUrl: string,
  opts: CeremonyOptions = {},
): Promise<Ceremony> {
  const resp = await postCeremony(request, adminUrl, opts);
  if (!resp.ok()) {
    throw new Error(`ceremony/initialize: ${resp.status()} ${await resp.text()}`);
  }
  const body = (await resp.json()) as Record<string, unknown>;
  const certPem = body["admin_cert_pem"];
  const keyB64 = body["admin_key_pem"];
  if (typeof certPem !== "string" || typeof keyB64 !== "string") {
    throw new Error("ceremony/initialize: no generated admin credential in the answer");
  }
  const issued = (body["holders"] ?? []) as { username: string; cert_pem: string }[];
  for (const h of opts.officers ?? []) {
    const cert = issued.find((i) => i.username === h.username);
    if (!cert) throw new Error(`ceremony/initialize: no certificate issued to ${h.username}`);
    writeFileSync(h.certPath, cert.cert_pem);
  }
  await waitForHealthExported(adminUrl, 60_000);
  return {
    body,
    // The generated key is []byte on the wire: base64 of its PEM.
    admin: { certPem, keyPem: Buffer.from(keyB64, "base64").toString() },
    soPin: opts.soPin ?? CEREMONY_SO_PIN,
  };
}

/**
 * registerVolumePool creates the catalog record of a volume pool the daemon's
 * YAML maps to a directory (storage.volume_pools) and waits until this node
 * reports it ready. A per-tenant barrier allocates its store from the pool;
 * a pool only in the YAML is not served ("pool not found").
 */
export async function registerVolumePool(
  request: APIRequestContext,
  adminUrl: string,
  name = "default",
): Promise<void> {
  const created = await request.post(`${adminUrl}/v1/volume-pools`, {
    data: { name, provider: "dir", capacityBytes: 1 << 30 },
  });
  if (created.status() !== 201) {
    throw new Error(`volume-pools create ${name}: ${created.status()} ${await created.text()}`);
  }
  const deadline = Date.now() + 30_000;
  for (;;) {
    const got = await request.get(`${adminUrl}/v1/volume-pools/${encodeURIComponent(name)}`);
    if (got.ok() && ((await got.json()) as { nodes?: { ready?: number } }).nodes?.ready === 1) return;
    if (Date.now() >= deadline) throw new Error(`volume pool ${name} not ready within 30s`);
    await new Promise((r) => setTimeout(r, 250));
  }
}

/**
 * tenantCreateBody is a POST /v1/tenants body: onboarding enrols the tenant's
 * first admin from a CSR (admin_username, admin_csr_pem), so a fresh key is
 * generated for it.
 */
export function tenantCreateBody(
  id: string,
  name: string,
  isolationType: "prefix" | "dedicated",
): Record<string, unknown> {
  const admin = newHolder(`${id}-admin`, "custodian");
  return {
    id,
    name,
    isolation_type: isolationType,
    admin_username: admin.username,
    admin_csr_pem: admin.csrPem,
  };
}
