// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// Tenant keys page helpers: each keyring version's state, and the refusal
// texts that say what failed and how to fix it (docs/tenant-dek/api.md#errors).

import { TransportError } from "@qrdb/sdk";
import type { TenantDEKStatus, TenantDEKVersion } from "@qrdb/sdk";

export type VersionState = "current" | "active" | "retired";

/** current for the version new encryptions use, active for an older one that still decrypts, retired for one whose key is destroyed. */
export function versionState(status: TenantDEKStatus, v: TenantDEKVersion): VersionState {
  if (v.retiredAt) return "retired";
  return v.version === status.currentVersion ? "current" : "active";
}

/** A version may be retired when it is neither current nor already retired. */
export function retirable(status: TenantDEKStatus, v: TenantDEKVersion): boolean {
  return versionState(status, v) === "active";
}

export type DEKAction = "status" | "rotate" | "retire" | "rewrap";

function message(err: unknown): string {
  const msg = err instanceof Error ? err.message : String(err);
  // The REST transport prefixes the method, path and status, which the text already names.
  return msg.replace(/^transport: request \S+ \S+ failed \(status \d+\): /, "").replace(/\.+$/, "");
}

/**
 * The HTTP status of a refusal: REST carries it; the desktop binding carries
 * only the server's message, so the keyring's error texts are matched.
 */
export function refusalStatus(err: unknown): number | undefined {
  if (err instanceof TransportError && err.statusCode !== undefined) return err.statusCode;
  const m = message(err);
  if (/no key directory configured/i.test(m)) return 501;
  if (/keyring unavailable|sealed/i.test(m)) return 503;
  if (/cannot be retired|cannot retire|retired|concurrent writers/i.test(m)) return 409;
  if (/unknown key version/i.test(m)) return 404;
  if (/may not use the keyring|cross-tenant|permission denied|forbidden/i.test(m)) return 403;
  if (/ciphertext|aad|base64/i.test(m)) return 400;
  return undefined;
}

/** What failed and how to fix it, for an action on the caller's keyring. */
export function refusalText(action: DEKAction, err: unknown, tenantId: string, version?: number): string {
  const server = message(err);
  const tenant = tenantId === "" ? "the tenant's ID" : `"${tenantId}"`;
  switch (refusalStatus(err)) {
    case 501:
      return `qrdbd has no key directory for the software key-wrap provider. Start qrdbd with --dek-key-dir <dir> holding a 32-byte key file named ${tenant}, then retry.`;
    case 503:
      return "The tenant is sealed or its keyring store is unavailable. Unseal the tenant in Seal Manager, then retry.";
    case 403:
      return action === "rotate" || action === "retire"
        ? `Your role may not ${action} tenant keys: it needs dek:${action} (built-in Admin role). Ask an administrator.`
        : `Your role may not ${action === "rewrap" ? "rewrap ciphertexts" : "read the keyring"}: it needs dek:${action} (built-in Admin or Operator role). Ask an administrator.`;
    case 409:
      if (action === "retire") {
        return `Version ${version ?? ""} was not retired: ${server}. Rotate first so another version is current; a retired version stays retired.`;
      }
      if (action === "rewrap") {
        return `The ciphertext was not rewrapped: ${server}. Its version's key is destroyed, so it can no longer be read.`;
      }
      return `${server}. Another change reached the keyring first; refresh and retry.`;
    case 404:
      if (action === "retire") return `Version ${version ?? ""} does not exist in this keyring. Refresh the list and pick a listed version.`;
      return "This server does not serve tenant keys: it runs without the DEK service.";
    case 400:
      if (action === "rewrap") {
        return `The ciphertext was not rewrapped: ${server}. Paste the base64 ciphertext exactly as stored, and the same base64 AAD given at encryption (empty if none).`;
      }
      return `${server}. Check the key-wrap provider and key reference configured for this tenant.`;
    default:
      return `${server}. Check the connection, then retry.`;
  }
}
