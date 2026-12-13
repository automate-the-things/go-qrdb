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
 * the server's request_id, tenant_id and client_ip to requestId, tenantId and
 * clientIp, while the desktop (Wails) transport keeps sdk/go's requestID,
 * tenantID and clientIP. Both are read.
 */
export type WireAuditEvent = AuditEvent & {
  readonly requestId?: string;
  readonly tenantId?: string;
  readonly clientIp?: string;
};

/** The event's request trace id, or "". */
export function requestIdOf(e: WireAuditEvent): string {
  return e.requestId ?? e.requestID ?? "";
}

/** The event's tenant, or "" for a cluster-level event. */
export function tenantIdOf(e: WireAuditEvent): string {
  return e.tenantId ?? e.tenantID ?? "";
}

/** The event's client IP address, or "". */
export function clientIpOf(e: WireAuditEvent): string {
  return e.clientIp ?? e.clientIP ?? "";
}

/** The fields of an event that name one spelling for each value; never part of a fingerprint. */
const WIRE_SPELLINGS = new Set(["requestId", "requestID", "tenantId", "tenantID", "clientIp", "clientIP", "key"]);

/** JSON of v with every object's keys sorted, at any depth; undefined members are dropped as JSON drops them. */
function canonicalJSON(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map((x) => (x === undefined ? "null" : canonicalJSON(x))).join(",")}]`;
  if (v !== null && typeof v === "object") {
    const entries = Object.entries(v as Record<string, unknown>)
      .filter(([, x]) => x !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([k, x]) => `${JSON.stringify(k)}:${canonicalJSON(x)}`).join(",")}}`;
  }
  return JSON.stringify(v) ?? "null";
}

/** The complete event in one spelling per field, as canonical JSON. */
function normalizedRecord(e: WireAuditEvent): string {
  const record: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(e)) {
    if (!WIRE_SPELLINGS.has(k)) record[k] = v;
  }
  record.requestID = requestIdOf(e);
  record.tenantID = tenantIdOf(e);
  record.clientIP = clientIpOf(e);
  return canonicalJSON(record);
}

/** cyrb53: a 53-bit string hash, seeded; two seeds give the fingerprint 106 bits. */
function hash53(s: string, seed: number): string {
  let h1 = 0xdeadbeef ^ seed;
  let h2 = 0x41c6ce57 ^ seed;
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    h1 = Math.imul(h1 ^ c, 2654435761);
    h2 = Math.imul(h2 ^ c, 1597334677);
  }
  h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909);
  h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909);
  return (4294967296 * (2097151 & h2) + (h1 >>> 0)).toString(16).padStart(14, "0");
}

/**
 * An event's key: a fingerprint of the complete event (every field, role,
 * client IP and attributes included, each wire spelling read as one), so an
 * open sheet names the event and not its position in the list: after a
 * refetch the sheet shows the same event or closes, never another one. Audit
 * events carry no id of their own.
 */
export function eventKey(e: WireAuditEvent): string {
  const record = normalizedRecord(e);
  return hash53(record, 0) + hash53(record, 0x9e3779b9);
}

export type AuditRow = WireAuditEvent & { readonly key: string };

/**
 * Keyed rows built a page at a time. A query's response starts the list over
 * (reset); a cursor page is appended (append), which fingerprints only the
 * page's own events and carries the occurrence counts over, so loading page
 * n costs that page alone, not every event loaded before it. Each call
 * returns a new array (for $state.raw); rows already built are reused as is.
 */
export class AuditRowKeyer {
  #seen = new Map<string, number>();
  #rows: AuditRow[] = [];

  /** Forgets every row and occurrence count, then keys events as the whole list. */
  reset(events: readonly WireAuditEvent[]): AuditRow[] {
    this.#seen = new Map();
    this.#rows = [];
    return this.append(events);
  }

  /** Keys events as the next rows of the list; a repeat of an earlier row gets its occurrence number. */
  append(events: readonly WireAuditEvent[]): AuditRow[] {
    const added = events.map((e) => {
      const base = eventKey(e);
      const n = (this.#seen.get(base) ?? 0) + 1;
      this.#seen.set(base, n);
      return { ...e, key: n === 1 ? base : `${base}~${n}` };
    });
    this.#rows = [...this.#rows, ...added];
    return this.#rows;
  }
}

/** The events with their keys; a repeat of an identical event gets its occurrence number (~2, ~3, ...). */
export function auditRows(events: readonly WireAuditEvent[]): AuditRow[] {
  return new AuditRowKeyer().reset(events);
}

/** The row an audit sheet id names, or null when it names none of them. */
export function selectedRow(sheet: string, rows: readonly AuditRow[]): AuditRow | null {
  if (!sheet.startsWith(AUDIT_SHEET_PREFIX)) return null;
  const key = sheet.slice(AUDIT_SHEET_PREFIX.length);
  return rows.find((r) => r.key === key) ?? null;
}

/**
 * Whether an open audit sheet names an event the last successful load no
 * longer holds (filtered out, or gone after a refetch), so the page should
 * close it and drop sheet from the URL. okRows are the rows of the last load
 * that succeeded, null before any has: a failed load never makes a sheet
 * stale, and while a load is in flight nothing is stale yet.
 */
export function isStaleSheet(sheet: string, okRows: readonly AuditRow[] | null, loading: boolean): boolean {
  if (loading || okRows === null || !sheet.startsWith(AUDIT_SHEET_PREFIX)) return false;
  return selectedRow(sheet, okRows) === null;
}

/**
 * Whether a query's response may still change the page: only the latest
 * request (generation `gen` of the `latest` handed out) sets the rows, the
 * cursor, the loading state or the last good load. A response that arrives
 * after a newer query started -- an Apply answered after the Clear that
 * followed it -- is dropped, so it cannot show the older filter's rows or
 * close a sheet whose event the newer query returns.
 */
export function isCurrentRequest(gen: number, latest: number): boolean {
  return gen === latest;
}
