// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

import type { AuditEvent } from "@qrdb/sdk";

const FNV64_OFFSET = BigInt("0xcbf29ce484222325");
const FNV64_PRIME = BigInt("0x100000001b3");

/**
 * auditEventKey returns a short, deterministic hex key for an audit event,
 * the FNV-1a 64-bit digest of its own identifying fields (timestamp,
 * prevHash, requestID, actor, tenantID, action, resource, outcome, in that
 * order; a missing field hashes as ""). The audit page keys its detail
 * sheet (?sheet=audit-<key>) on it, so the sheet follows the event and not
 * its position in the current result list. Each field is length-prefixed,
 * so no two field tuples share an encoding.
 */
export function auditEventKey(e: AuditEvent): string {
  const fields = [
    e.timestamp,
    e.prevHash ?? "",
    e.requestID ?? "",
    e.actor,
    e.tenantID ?? "",
    e.action,
    e.resource,
    e.outcome,
  ];
  const text = fields.map((f) => `${(f ?? "").length}:${f ?? ""}`).join("");
  let hash = FNV64_OFFSET;
  for (const byte of new TextEncoder().encode(text)) {
    hash ^= BigInt(byte);
    hash = BigInt.asUintN(64, hash * FNV64_PRIME);
  }
  return hash.toString(16).padStart(16, "0");
}
