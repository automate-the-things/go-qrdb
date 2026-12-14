// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * ceremony.ts
 *
 * Brings a sealed qrdbd's system barrier up the only way qrdbd allows: the
 * first-boot ceremony, POST /v1/ceremony/initialize (what `qrdb init` sends).
 * qrdbd refuses POST /v1/barrier/initialize and /v1/barrier/shamir/initialize
 * with 409 (service.SystemBarrierInitRefusedError, docs/barrier-seal/api.md),
 * so a real-backend spec never calls them for the system barrier.
 *
 * The ceremony provisions the SO and user PINs, generates the bootstrap admin
 * credential (admin_generate: the dev/test path) and initializes the barrier
 * in the same call: a passphrase barrier with `secret`, a Shamir barrier with
 * `threshold` and the share holders named up front in `officers`, whose
 * issued certificates come back in the response's `holders`. Once a PIN is
 * provisioned, sealing a passphrase barrier carries it in `so_pin`.
 */

import type { APIRequest, APIRequestContext } from "playwright-core";
import { b64, waitForHealthExported } from "./daemon-helpers.ts";

/** The SO PIN every ceremony here provisions unless told otherwise. */
export const CEREMONY_SO_PIN = "so-pin-seal-e2e";
/** The user PIN every ceremony here provisions unless told otherwise. */
export const CEREMONY_USER_PIN = "user-pin-seal-e2e";

/** A share holder named in the ceremony request. */
export interface CeremonyOfficer {
  username: string;
  role: "so" | "custodian";
  csr_pem: string;
}

/** A share holder's issued certificate in the ceremony response. */
export interface CeremonyHolderCert {
  username: string;
  role: string;
  cert_pem: string;
}

/** The fields of the ceremony response the specs read. */
export interface CeremonyResult {
  state: string;
  share_count: number;
  holders?: CeremonyHolderCert[];
  admin_cert_pem?: string;
  /** Base64 of the generated admin private key PEM (admin_generate). */
  admin_key_pem?: string;
  admin_credential_source?: string;
}

/** What a ceremony brings up. */
export interface CeremonyOptions {
  /** The passphrase barrier's secret (plain text; sent base64). */
  secret?: string;
  /** Shamir threshold; with threshold >= 2 officers are required. */
  threshold?: number;
  /** Shamir share holders, named up front. */
  officers?: CeremonyOfficer[];
  soPin?: string;
  userPin?: string;
}

/** ceremonyBody builds the POST /v1/ceremony/initialize JSON body. */
export function ceremonyBody(opts: CeremonyOptions = {}): Record<string, unknown> {
  return {
    so_pin: opts.soPin ?? CEREMONY_SO_PIN,
    user_pin: opts.userPin ?? CEREMONY_USER_PIN,
    admin_generate: true,
    ...(opts.secret !== undefined ? { secret: b64(opts.secret) } : {}),
    ...(opts.threshold !== undefined ? { threshold: opts.threshold } : {}),
    ...(opts.officers !== undefined ? { officers: opts.officers } : {}),
  };
}

/** ceremonyInitialize posts the ceremony and returns its status and body. */
export async function ceremonyInitialize(
  request: APIRequestContext,
  adminUrl: string,
  opts: CeremonyOptions = {},
): Promise<{ status: number; body: CeremonyResult }> {
  const resp = await request.post(`${adminUrl}/v1/ceremony/initialize`, {
    data: ceremonyBody(opts),
  });
  const text = await resp.text();
  let body: CeremonyResult;
  try {
    body = JSON.parse(text) as CeremonyResult;
  } catch {
    throw new Error(`ceremony initialize: ${resp.status()} ${text.slice(0, 300)}`);
  }
  return { status: resp.status(), body };
}

/**
 * initSystemBarrier runs the ceremony, fails on any answer but 200, and
 * waits until the daemon has left the sealed window (/health 200).
 */
export async function initSystemBarrier(
  request: APIRequestContext,
  adminUrl: string,
  opts: CeremonyOptions = {},
  timeoutMs = 60_000,
): Promise<CeremonyResult> {
  const { status, body } = await ceremonyInitialize(request, adminUrl, opts);
  if (status !== 200) {
    throw new Error(`ceremony initialize: ${status} ${JSON.stringify(body).slice(0, 300)}`);
  }
  await waitForHealthExported(adminUrl, timeoutMs);
  return body;
}

/**
 * ensureVolumePool creates `name` in the replicated pool catalog. A pool in
 * storage.volume_pools is served only once the catalog has it, and a
 * per-tenant barrier allocates its store from it. 409 (already there) is fine.
 */
export async function ensureVolumePool(
  request: APIRequestContext,
  adminUrl: string,
  name = "default",
): Promise<void> {
  const resp = await request.post(`${adminUrl}/v1/volume-pools`, { data: { name } });
  if (!resp.ok() && resp.status() !== 409) {
\1
/**
 * ceremonyAdminContext is a request context authenticated as the bootstrap
 * admin the ceremony generated (admin_cert_pem, and admin_key_pem as base64
 * of the key PEM). qrdbd writes no admin credential to disk; the ceremony
 * response is the only place it is returned.
 */
export async function ceremonyAdminContext(
  apiRequest: APIRequest,
  adminUrl: string,
  result: CeremonyResult,
): Promise<APIRequestContext> {
  if (!result.admin_cert_pem || !result.admin_key_pem) {
    throw new Error("ceremony response carries no generated admin credential");
  }
  return apiRequest.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [
      {
        origin: adminUrl,
        cert: Buffer.from(result.admin_cert_pem),
        key: Buffer.from(result.admin_key_pem, "base64"),
      },
    ],
  });
}
