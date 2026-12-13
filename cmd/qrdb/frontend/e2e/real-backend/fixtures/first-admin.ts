// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * first-admin.ts
 *
 * A tenant exists only with its first admin bound (SPEC row
 * tenant-first-admin): POST /v1/tenants names `admin_username` and one of
 * `admin_csr_pem` / `admin_cert_pem`, or it is refused with 400
 * (docs/multi-tenancy/api.md). These helpers give a create body its first
 * admin, enrolled from a fresh P-256 key, the way the DOM tier's fixture
 * (e2e/dom/fixtures/dom-daemon.ts) onboards its tenants.
 */

import { execFileSync } from "child_process";
import { generateKeyPairSync } from "crypto";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";

/** A PKCS#10 CSR (PEM) for CN=cn over a fresh P-256 key. */
export function freshCSR(cn: string): string {
  const { privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const keyPem = privateKey.export({ type: "pkcs8", format: "pem" }).toString();
  const dir = mkdtempSync(join(tmpdir(), "qrdb-real-csr-"));
  try {
    const keyPath = join(dir, "key.pem");
    writeFileSync(keyPath, keyPem, { mode: 0o600 });
    return execFileSync("openssl", ["req", "-new", "-sha256", "-key", keyPath, "-subj", `/CN=${cn}`]).toString();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** The REST create body's first-admin fields, for tenant `tenantId`. */
export function firstAdmin(tenantId: string): { admin_username: string; admin_csr_pem: string } {
  const username = `${tenantId}-admin`;
  return { admin_username: username, admin_csr_pem: freshCSR(username) };
}

/** The SDK create request's first-admin fields, for tenant `tenantId`. */
export function sdkFirstAdmin(tenantId: string): { adminUsername: string; adminCsrPem: string } {
  const { admin_username, admin_csr_pem } = firstAdmin(tenantId);
  return { adminUsername: admin_username, adminCsrPem: admin_csr_pem };
}
