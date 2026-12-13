// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * firstboot.ts
 *
 * The first-boot ceremony against a real, auth-enabled qrdbd.
 *
 * An auth-enabled node requires the seal subsystem (docs/firstboot/user.md),
 * so a fresh node boots into the sealed window and waits for `qrdb init`:
 * /health answers 503 until the ceremony runs. qrdbd itself writes only the
 * node TLS material (node-cert.pem, node-key.pem, ca.pem); the bootstrap
 * admin's certificate is issued and bound through the ceremony
 * (docs/12-configuration.md, auth.enabled), never written into the data
 * directory. runFirstBoot runs that ceremony the way `qrdb init --admin-csr`
 * does — POST /v1/ceremony/initialize with the SO and User PINs and a CSR
 * made from a key that never leaves the test — and keeps the issued
 * certificate and the key in a private directory outside the data dir.
 */

import { execFileSync } from "child_process";
import { generateKeyPairSync } from "crypto";
import { mkdtempSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";

/** The SO PIN the fixture's ceremony provisions. */
export const FIRSTBOOT_SO_PIN = "so-pin-firstboot-e2e";
/** The User PIN the fixture's ceremony provisions. */
export const FIRSTBOOT_USER_PIN = "user-pin-firstboot-e2e";

/** A client certificate and its key, as PEM. */
export interface ClientCredential {
  certPem: string;
  keyPem: string;
}

/** GET /v1/barrier/status, as the daemon reports it. */
export interface BarrierStatus {
  initialized: boolean;
  sealed: boolean;
  strategy: string;
}

/** The parts of the POST /v1/ceremony/initialize answer the specs check. */
export interface CeremonyResult {
  state: string;
  ca_cert_pem: string;
  admin_cert_pem: string;
  admin_credential_source: string;
}

/** What runFirstBoot leaves behind. */
export interface FirstBoot {
  /** The ceremony's answer. */
  ceremony: CeremonyResult;
  /** The barrier status the sealed window reported before the ceremony. */
  preInitBarrier: BarrierStatus;
  /** The ceremony-issued admin credential. */
  admin: ClientCredential;
  /** The admin's CSR, made from admin.keyPem. */
  adminCsrPem: string;
  /** Private directory (mode 0700) holding the credential files. */
  credentialDir: string;
  /** The issued admin certificate, mode 0600. */
  adminCertPath: string;
  /** The admin's private key, mode 0600. */
  adminKeyPath: string;
}

/**
 * daemonRequest calls the daemon's REST API (self-signed TLS), presenting
 * cred as the client certificate when given.
 */
export async function daemonRequest(
  adminUrl: string,
  method: string,
  path: string,
  body?: unknown,
  cred?: ClientCredential,
): Promise<{ status: number; text: string; json: unknown }> {
  const https = await import("https");
  return new Promise((resolve, reject) => {
    const payload =
      body === undefined ? "" : typeof body === "string" ? body : JSON.stringify(body);
    const contentType = typeof body === "string" ? "text/plain" : "application/json";
    const req = https.default.request(
      `${adminUrl}${path}`,
      {
        method,
        rejectUnauthorized: false,
        timeout: 20_000,
        ...(cred !== undefined ? { cert: cred.certPem, key: cred.keyPem } : {}),
        headers: payload
          ? { "Content-Type": contentType, "Content-Length": Buffer.byteLength(payload) }
          : {},
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (c: Buffer) => chunks.push(c));
        res.on("end", () => {
          const text = Buffer.concat(chunks).toString();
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
    req.on("timeout", () => req.destroy(new Error(`${method} ${path}: timed out`)));
    req.end(payload);
  });
}

/** A fresh P-256 key (PKCS#8 PEM) and a CSR for CN=cn over it. */
function keyAndCSR(dir: string, cn: string): { keyPem: string; keyPath: string; csrPem: string } {
  const { privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const keyPem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  const keyPath = join(dir, "admin-key.pem");
  writeFileSync(keyPath, keyPem, { mode: 0o600 });
  // openssl builds the CSR: Node's crypto has no CSR builder.
  const csrPem = execFileSync("openssl", ["req", "-new", "-sha256", "-key", keyPath, "-subj", `/CN=${cn}`], {
    stdio: ["ignore", "pipe", "ignore"],
  }).toString();
  return { keyPem, keyPath, csrPem };
}

/**
 * runFirstBoot runs the first-boot ceremony on a daemon waiting in its sealed
 * window: it records the pre-ceremony barrier status, POSTs
 * /v1/ceremony/initialize with the PINs and an admin CSR, and writes the
 * issued certificate next to the key in a private directory. The caller
 * waits for /health afterwards and removes credentialDir when done.
 */
export async function runFirstBoot(adminUrl: string): Promise<FirstBoot> {
  const status = await daemonRequest(adminUrl, "GET", "/v1/barrier/status");
  if (status.status !== 200) {
    throw new Error(`pre-ceremony barrier status ${status.status}: ${status.text.slice(0, 300)}`);
  }
  const preInitBarrier = status.json as BarrierStatus;

  const credentialDir = mkdtempSync(join(tmpdir(), "qrdb-firstboot-admin-"));
  const { keyPem, keyPath, csrPem } = keyAndCSR(credentialDir, "admin");
  const init = await daemonRequest(adminUrl, "POST", "/v1/ceremony/initialize", {
    so_pin: FIRSTBOOT_SO_PIN,
    user_pin: FIRSTBOOT_USER_PIN,
    admin_csr_pem: csrPem,
  });
  const ceremony = init.json as CeremonyResult | null;
  if (init.status >= 300 || !ceremony?.admin_cert_pem) {
    throw new Error(`ceremony initialize returned ${init.status}: ${init.text.slice(0, 300)}`);
  }
  const adminCertPath = join(credentialDir, "admin-cert.pem");
  writeFileSync(adminCertPath, ceremony.admin_cert_pem, { mode: 0o600 });

  return {
    ceremony,
    preInitBarrier,
    admin: { certPem: ceremony.admin_cert_pem, keyPem },
    adminCsrPem: csrPem,
    credentialDir,
    adminCertPath,
    adminKeyPath: keyPath,
  };
}
