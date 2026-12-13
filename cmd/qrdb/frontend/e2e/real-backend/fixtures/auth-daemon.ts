// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * auth-daemon.ts
 *
 * Daemon fixture variant with auth-enabled=true.
 *
 * This fixture spawns an ephemeral qrdbd process with authentication and
 * TLS client certificate verification enabled, then runs the first-boot
 * ceremony (what `qrdb init` does) before waiting for /health.
 *
 * An auth-enabled node requires the seal subsystem (docs/firstboot/user.md):
 * on first start it waits sealed (/health 503, the sealed-window listener
 * serving /v1/barrier/*) until `qrdb init` brings the barrier up and binds the
 * bootstrap admin. The daemon itself writes only node-cert.pem, node-key.pem
 * and ca.pem; it never writes an admin certificate. The bootstrap admin's
 * certificate is issued through the ceremony (docs/12-configuration.md), here
 * by its generate path, and returned to the caller once.
 *
 * The fixture exposes:
 *   - adminUrl: the HTTPS base URL
 *   - dataDir: the temporary data directory
 *   - adminCertPem / adminKeyPem: the ceremony-issued admin mTLS credential
 *   - adminCertPath / adminKeyPath: the client's copy of that credential,
 *     saved outside the data directory (as an operator saves `qrdb init`'s)
 *   - caCertPath: path to the daemon-written CA cert (for trust anchoring)
 */

import { test as base } from "@playwright/test";
import { spawn } from "child_process";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, dirname } from "path";
import { fileURLToPath } from "url";
import {
  findFreePort,
  supervise,
  waitForHealthExported,
  waitForSealedWindow,
} from "./daemon-helpers.ts";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

function qrdbdBin(): string {
  return (
    process.env["QRDBD_BIN"] ??
    join(__dirname, "..", "..", "..", "..", "..", "..", "bin", "qrdbd")
  );
}

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

export interface AuthDaemonInfo {
  adminUrl: string;
  adminPort: number;
  raftPort: number;
  grpcPort: number;
  dataDir: string;
  /** The bootstrap admin's certificate, as the ceremony returned it. */
  adminCertPem: string;
  /** The bootstrap admin's private key (generate path; returned once). */
  adminKeyPem: string;
  /** The ceremony's admin_credential_source ("generated" here). */
  adminCredentialSource: string;
  /** The CA certificate the ceremony response carries. */
  ceremonyCaCertPem: string;
  /** The client's copy of adminCertPem, outside the data directory. */
  adminCertPath: string;
  /** The client's copy of adminKeyPem, outside the data directory. */
  adminKeyPath: string;
  /** Path to ca.pem used to verify the daemon's TLS cert. */
  caCertPath: string;
  /** Path to node-cert.pem written on first boot. */
  nodeCertPath: string;
  /** Path to node-key.pem written on first boot. */
  nodeKeyPath: string;
}

export type AuthDaemonFixtures = {
  authDaemon: AuthDaemonInfo;
};

// ---------------------------------------------------------------------------
// Fixture implementation
// ---------------------------------------------------------------------------

/** The bootstrap admin credential the first-boot ceremony issues. */
export interface CeremonyAdminCredential {
  adminCertPem: string;
  adminKeyPem: string;
  adminCredentialSource: string;
  ceremonyCaCertPem: string;
}

/**
 * Runs the first-boot ceremony (what `qrdb init` does) against a node waiting
 * sealed: POST /v1/ceremony/initialize with the default barrier strategy and
 * the generate admin path (dev/test only, docs/firstboot/user.md). Returns
 * the issued admin credential; the key is returned exactly once.
 */
export async function initializeCeremony(adminUrl: string): Promise<CeremonyAdminCredential> {
  const https = await import("https");
  const body = JSON.stringify({
    so_pin: "so-pin-auth-e2e",
    user_pin: "user-pin-auth-e2e",
    admin_generate: true,
  });
  const res = await new Promise<{ status: number; text: string }>((resolve, reject) => {
    const req = https.default.request(
      `${adminUrl}/v1/ceremony/initialize`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) },
      },
      (r) => {
        let text = "";
        r.on("data", (c: Buffer) => (text += c.toString()));
        r.on("end", () => resolve({ status: r.statusCode ?? 0, text }));
      },
    );
    req.on("error", reject);
    req.end(body);
  });
  let json: {
    admin_cert_pem?: string;
    admin_key_pem?: string;
    admin_credential_source?: string;
    ca_cert_pem?: string;
  } | null = null;
  try {
    json = JSON.parse(res.text) as typeof json;
  } catch {
    json = null;
  }
  if (res.status >= 300 || !json?.admin_cert_pem || !json.admin_key_pem) {
    throw new Error(`ceremony initialize returned ${res.status}: ${res.text.slice(0, 300)}`);
  }
  return {
    adminCertPem: json.admin_cert_pem,
    // The generated key is []byte on the wire: base64 of its PEM.
    adminKeyPem: Buffer.from(json.admin_key_pem, "base64").toString(),
    adminCredentialSource: json.admin_credential_source ?? "",
    ceremonyCaCertPem: json.ca_cert_pem ?? "",
  };
}

export const test = base.extend<AuthDaemonFixtures>({
  authDaemon: async ({}, use) => {
    const [adminPort, raftPort, grpcPort] = await Promise.all([
      findFreePort(),
      findFreePort(),
      findFreePort(),
    ]);

    const dataDir = mkdtempSync(join(tmpdir(), "qrdb-auth-e2e-"));

    const args = [
      "start",
      "--data-dir",
      dataDir,
      "--listen",
      `127.0.0.1:${raftPort}`,
      "--raft-address",
      `127.0.0.1:${raftPort}`,
      "--admin-port",
      String(adminPort),
      "--grpc-port",
      String(grpcPort),
      // Auth enabled: the node waits sealed for the ceremony. No explicit
      // --tls-client-auth: the auth-derived default is
      // VerifyClientCertIfGiven, so public endpoints work without a
      // client cert while the cert is validated when provided.
      "--auth-enabled=true",
      "--discovery",
      "static",
      "--peers",
      `1=127.0.0.1:${raftPort}`,
      "--replica-id",
      "1",
      "--log-level",
      "warn",
      "--enable-grpc=false",
      "--enable-unix=false",
      "--enable-quic=false",
      "--enable-mcp=false",
    ];

    const proc = spawn(qrdbdBin(), args, {
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env, NO_COLOR: "1" },
    });

    // Drains stdout/stderr into a tail, records the exit, and reaps the
    // process if the worker exits without this teardown.
    const sup = supervise(proc);

    const adminUrl = `https://127.0.0.1:${adminPort}`;
    const credDir = mkdtempSync(join(tmpdir(), "qrdb-auth-e2e-cred-"));
    const cleanup = (): void => {
      for (const dir of [dataDir, credDir]) {
        try {
          rmSync(dir, { recursive: true, force: true });
        } catch {
          // best effort
        }
      }
    };

    let info: AuthDaemonInfo;
    try {
      await waitForSealedWindow(adminUrl, undefined, sup.exitStatus);
      const issued = await initializeCeremony(adminUrl);
      const adminCertPath = join(credDir, "admin-cert.pem");
      const adminKeyPath = join(credDir, "admin-key.pem");
      writeFileSync(adminCertPath, issued.adminCertPem, { mode: 0o600 });
      writeFileSync(adminKeyPath, issued.adminKeyPem, { mode: 0o600 });
      info = {
        adminUrl,
        adminPort,
        raftPort,
        grpcPort,
        dataDir,
        ...issued,
        adminCertPath,
        adminKeyPath,
        caCertPath: join(dataDir, "ca.pem"),
        nodeCertPath: join(dataDir, "node-cert.pem"),
        nodeKeyPath: join(dataDir, "node-key.pem"),
      };
      await waitForHealthExported(adminUrl, undefined, sup.exitStatus);
    } catch (err) {
      const exit = sup.exitStatus() ?? "still running (stopped by fixture)";
      await sup.stop();
      cleanup();
      throw new Error(
        `[auth-daemon] first boot failed.\nArgs: ${args.join(" ")}\nExit: ${exit}\nOutput tail:\n${sup.outputTail()}\nOriginal: ${err}`,
        { cause: err },
      );
    }

    await use(info);

    // Wait for the exit (SIGKILL after the grace period) so the next
    // test's daemon never races this one for CPU, ports or files.
    await sup.stop();
    cleanup();
  },
});

export { expect } from "@playwright/test";
