// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Audit page rows: each event's stable key, which names the event in the
 * URL (?sheet=audit-<key>), and the rule for when an open sheet is stale.
 */

import type { AuditEvent } from "@qrdb/sdk";

/** The sheet id prefix of an audit event's detail. */
export const AUDIT_SHEET_PREFIX = "audit-";

/**
 * An audit event as the transports deliver it: the REST transport camel-cases
 * the server's request_id and tenant_id to requestId and tenantId, while the
 * desktop (Wails) transport keeps sdk/go's requestID and tenantID. Both are read.
 */
export type WireAuditEvent = AuditEvent & {
  readonly requestId?: string;
  readonly tenantId?: string;
};

/** The event's request trace id, or "". */
export function requestIdOf(e: WireAuditEvent): string {
  return e.requestId ?? e.requestID ?? "";
}

/** The event's tenant, or "" for a cluster-level event. */
export function tenantIdOf(e: WireAuditEvent): string {
  return e.tenantId ?? e.tenantID ?? "";
}

/**
 * An event's key, built from the event's own fields (outcome included) and
 * URL-encoded, so an open sheet names the event and not its position in the
 * list: after a refetch the sheet shows the same event or closes, never
 * another one.
 */
export function eventKey(e: WireAuditEvent): string {
  return encodeURIComponent(
    JSON.stringify([
      e.timestamp,
      e.actor,
      e.action,
      e.resource,
      e.outcome,
      requestIdOf(e),
      e.prevHash ?? "",
      tenantIdOf(e),
    ]),
  );
}

export type AuditRow = WireAuditEvent & { readonly key: string };

/** The events with their keys; a repeat of an identical event gets its occurrence number (~2, ~3, ...). */
export function auditRows(events: readonly WireAuditEvent[]): AuditRow[] {
  const seen = new Map<string, number>();
  return events.map((e) => {
    const base = eventKey(e);
    const n = (seen.get(base) ?? 0) + 1;
    seen.set(base, n);
    return { ...e, key: n === 1 ? base : `${base}~${n}` };
  });
}

/** The row an audit sheet id names, or null when it names none of them. */
export function selectedRow(sheet: string, rows: readonly AuditRow[]): AuditRow | null {
  if (!sheet.startsWith(AUDIT_SHEET_PREFIX)) return null;
  const key = sheet.slice(AUDIT_SHEET_PREFIX.length);
  return rows.find((r) => r.key === key) ?? null;
}

/**
 * Whether an open audit sheet names an event the loaded list no longer holds
 * (filtered out, or gone after a refetch), so the page should close it and
 * drop sheet from the URL. While a load is in flight nothing is stale yet.
 */
export function isStaleSheet(sheet: string, rows: readonly AuditRow[], loading: boolean): boolean {
  if (loading || !sheet.startsWith(AUDIT_SHEET_PREFIX)) return false;
  return selectedRow(sheet, rows) === null;
}
