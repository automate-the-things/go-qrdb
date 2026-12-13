// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * ceremony.ts
 *
 * The first-boot ceremony (POST /v1/ceremony/initialize, what `qrdb init`
 * sends) against a real seal-enabled qrdbd.
 *
 * The ceremony is the only way a qrdbd system barrier is brought up: the
 * daemon refuses POST /v1/barrier/initialize and /v1/barrier/shamir/initialize
 * with 409 (docs/barrier-seal/api.md, "qrdbd refuses Initialize and
 * Initialize Shamir"). One call provisions the SO and User PINs, issues the
 * bootstrap admin's credential and initializes the barrier: with the
 * passphrase it carries, or, for a threshold of two or more, under Shamir
 * custody over the officers it names, each of whom gets a CA-issued
 * certificate and then claims its own envelope.
 *
 * The bootstrap admin's credential is generated (admin_generate, the
 * dev/test path): the response carries its certificate and its key, the key
 * base64 of its PEM.
 */

import { b64, waitForHealthExported } from "./daemon-helpers.ts";

/** The SO PIN every e2e ceremony provisions; seal, rekey and recovery need it. */
export const CEREMONY_SO_PIN = "so-pin-e2e";
/** The User PIN every e2e ceremony provisions. */
export const CEREMONY_USER_PIN = "user-pin-e2e";

/** An officer the ceremony names: its username, role and CSR. */
export interface CeremonyOfficer {
  username: string;
  role: string;
  csrPem: string;
}

/** A holder's certificate as the ceremony answers it. */
export interface CeremonyHolderCert {
  username: string;
  role: string;
  cert_pem: string;
}

/** The ceremony's answer, as JSON. */
export interface CeremonyResponse {
  spki_pin: string;
  ca_cert_pem: string;
  tls_cert_pem: string;
  state: string;
  share_count: number;
  holders?: CeremonyHolderCert[];
  admin_cert_pem?: string;
  admin_key_pem?: string;
  admin_credential_source?: string;
}

/** The bootstrap admin's generated credential, both PEM. */
export interface AdminCredential {
  cert: string;
  key: string;
}

/** A successful ceremony: its answer and the admin credential it issued. */
export interface CeremonyResult {
  response: CeremonyResponse;
  admin: AdminCredential;
}

/** A raw HTTP answer. */
export interface RawAnswer {
  status: number;
  text: string;
  json: unknown;
}

/**
 * postCeremonyInitialize POSTs body, over the default PINs and the generated
 * admin credential, to /v1/ceremony/initialize and returns the raw answer.
 * It does not fail on a refusal: specs asserting one read it here.
 */
export async function postCeremonyInitialize(adminUrl: string, body: Record<string, unknown>): Promise<RawAnswer> {
  const https = await import("https");
  const payload = JSON.stringify({
    so_pin: CEREMONY_SO_PIN,
    user_pin: CEREMONY_USER_PIN,
    admin_generate: true,
    ...body,
  });
  return await new Promise((resolve, reject) => {
    const req = https.default.request(
      `${adminUrl}/v1/ceremony/initialize`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(payload) },
      },
      (res) => {
        let text = "";
        res.on("data", (c: Buffer) => (text += c.toString()));
        res.on("end", () => {
          let json: unknown = null;
          try {
            json = text ? JSON.parse(text) : null;
          } catch {
            json = null;
          }
          resolve({ status: res.statusCode ?? 0, text, json });
        });
      },
    );
    req.on("error", reject);
    req.end(payload);
  });
}

/** mustCeremony runs the ceremony, fails on anything but 200, and waits for /health 200. */
async function mustCeremony(adminUrl: string, body: Record<string, unknown>): Promise<CeremonyResult> {
  const ans = await postCeremonyInitialize(adminUrl, body);
  const r = ans.json as CeremonyResponse | null;
  if (ans.status !== 200 || !r?.admin_cert_pem || !r.admin_key_pem) {
    throw new Error(`ceremony initialize: ${ans.status} ${ans.text.slice(0, 300)}`);
  }
  // The barrier is up: the sealed-window listener gives way to the full
  // server, which answers /health 200 once first boot has finished.
  await waitForHealthExported(adminUrl, 60_000);
  return {
    response: r,
    admin: { cert: r.admin_cert_pem, key: Buffer.from(r.admin_key_pem, "base64").toString() },
  };
}

/**
 * ceremonyPassphrase brings a passphrase system barrier up with secret, the
 * way `qrdb init --barrier-strategy passphrase` does, and waits until the
 * daemon is healthy. The SO PIN is CEREMONY_SO_PIN.
 */
export async function ceremonyPassphrase(adminUrl: string, secret: string): Promise<CeremonyResult> {
  return await mustCeremony(adminUrl, { secret: b64(secret) });
}

/**
 * ceremonyShamir brings a Shamir system barrier up, threshold-of-officers,
 * the way `qrdb init --barrier-strategy shamir --officers ...` does, and
 * waits until the daemon is healthy. The answer carries each officer's
 * certificate; no officer has claimed its envelope yet.
 */
export async function ceremonyShamir(
  adminUrl: string,
  officers: CeremonyOfficer[],
  threshold: number,
): Promise<CeremonyResult> {
  return await mustCeremony(adminUrl, {
    threshold,
    officers: officers.map((o) => ({ username: o.username, role: o.role, csr_pem: o.csrPem })),
  });
}
