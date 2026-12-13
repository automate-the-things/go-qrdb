// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * ceremony.ts
 *
 * Brings a sealed qrdbd's system barrier up the only way qrdbd allows: the
 * first-boot ceremony, POST /v1/ceremony/initialize (what `qrdb init` sends).
 * qrdbd refuses POST /v1/barrier/initialize and /v1/barrier/shamir/initialize
 * with 409 (service.SystemBarrierInitRefusedError, docs/barrier-seal/api.md),
 * so no real-backend spec initializes the system barrier through them.
 *
 * Every ceremony here selects the generated admin credential (admin_generate:
 * the dev/test path) and provisions an SO PIN and a user PIN; the SO PIN is
 * what a passphrase seal, a rekey and a revocation then carry.
 */

import type { APIRequestContext, APIResponse } from "playwright-core";
import { b64, waitForHealthExported } from "./daemon-helpers.ts";

/** The SO PIN every real-backend ceremony provisions unless told otherwise. */
export const CEREMONY_SO_PIN = "real-e2e-so-pin";
/** The user PIN every real-backend ceremony provisions. */
export const CEREMONY_USER_PIN = "real-e2e-user-pin";

/** The generated bootstrap admin's certificate and private key, both PEM. */
export interface CeremonyAdmin {
  certPem: string;
  keyPem: string;
}

/** The fields of a ceremony answer the specs read. */
export interface CeremonyAnswer {
  state: string;
  share_count: number;
  holders?: { username: string; role: string; cert_pem: string }[];
  admin_cert_pem?: string;
  /** base64 of the generated key's PEM ([]byte on the wire). */
  admin_key_pem?: string;
}

/**
 * postCeremony POSTs /v1/ceremony/initialize with the SO PIN, the user PIN
 * and the generated admin credential, plus fields (which may override any of
 * them), and returns the raw answer.
 */
export async function postCeremony(
  request: APIRequestContext,
  adminUrl: string,
  fields: Record<string, unknown> = {},
): Promise<APIResponse> {
  return request.post(`${adminUrl}/v1/ceremony/initialize`, {
    data: { so_pin: CEREMONY_SO_PIN, user_pin: CEREMONY_USER_PIN, admin_generate: true, ...fields },
  });
}

/** adminFrom decodes the generated admin credential of a ceremony answer. */
export function adminFrom(answer: CeremonyAnswer): CeremonyAdmin {
  if (!answer.admin_cert_pem || !answer.admin_key_pem) {
    throw new Error("ceremony answer carries no generated admin credential");
  }
  return { certPem: answer.admin_cert_pem, keyPem: Buffer.from(answer.admin_key_pem, "base64").toString() };
}

/**
 * ceremonyInitialize runs the ceremony, fails the test on a non-2xx answer,
 * waits for the full server to come up (the ceremony unseals the barrier and
 * the sealed-window listener is swapped for the full server) and returns the
 * parsed answer.
 */
export async function ceremonyInitialize(
  request: APIRequestContext,
  adminUrl: string,
  fields: Record<string, unknown> = {},
): Promise<CeremonyAnswer> {
  const resp = await postCeremony(request, adminUrl, fields);
  if (!resp.ok()) {
    throw new Error(`ceremony/initialize: ${resp.status()} ${await resp.text()}`);
  }
  const answer = (await resp.json()) as CeremonyAnswer;
  await waitForHealthExported(adminUrl, 60_000);
  return answer;
}

/**
 * initializePassphraseBarrier brings a passphrase barrier up under secret
 * through the ceremony and returns the generated admin credential.
 */
export async function initializePassphraseBarrier(
  request: APIRequestContext,
  adminUrl: string,
  secret: string,
): Promise<CeremonyAdmin> {
  return adminFrom(await ceremonyInitialize(request, adminUrl, { secret: b64(secret) }));
}
