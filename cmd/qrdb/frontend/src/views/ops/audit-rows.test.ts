// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// Unit tests for the audit page's row keys and stale-sheet rule (#1824).
// Run with `npm run test:unit` (Playwright's unit tier, playwright.unit.config.ts).

import { test } from "@playwright/test";
import assert from "node:assert/strict";
import {
  AUDIT_SHEET_PREFIX,
  AuditRowKeyer,
  auditRows,
  clientIpOf,
  eventKey,
  isCurrentRequest,
  isStaleSheet,
  requestIdOf,
  selectedRow,
  tenantIdOf,
} from "./audit-rows.ts";
import type { AuditRow, WireAuditEvent } from "./audit-rows.ts";

const bare: WireAuditEvent = {
  timestamp: "2026-12-01T10:00:00Z",
  actor: "admin",
  action: "unseal",
  resource: "barrier",
  outcome: "success",
};
const base: WireAuditEvent = { ...bare, requestId: "req-1", tenantId: "acme" };

/** The first two rows, asserted present. */
function two(rows: readonly AuditRow[]): [AuditRow, AuditRow] {
  const [a, b] = rows;
  assert.ok(a !== undefined && b !== undefined, "want two rows");
  return [a, b];
}

test("two events that differ only in outcome get different keys", () => {
  const denied: WireAuditEvent = { ...base, outcome: "denied:policy" };
  assert.notEqual(eventKey(base), eventKey(denied));

  const rows = auditRows([base, denied]);
  assert.equal(rows.length, 2);
  const [first, second] = two(rows);
  assert.notEqual(first.key, second.key);
  // Neither is a repeat of the other, so neither carries an occurrence suffix.
  assert.ok(!second.key.includes("~"));
  assert.equal(selectedRow(AUDIT_SHEET_PREFIX + second.key, rows)?.outcome, "denied:policy");
});

test("the key reads requestId and tenantId as the API sends them", () => {
  assert.notEqual(eventKey(base), eventKey({ ...base, requestId: "req-2" }));
  assert.notEqual(eventKey(base), eventKey({ ...base, tenantId: "other" }));
  assert.equal(requestIdOf(base), "req-1");
  assert.equal(tenantIdOf(base), "acme");
  // The desktop transport's requestID/tenantID spellings are read too.
  assert.equal(requestIdOf({ ...bare, requestID: "old" }), "old");
  assert.equal(tenantIdOf({ ...bare, tenantID: "acme" }), "acme");
  assert.equal(eventKey({ ...bare, tenantID: "acme", requestID: "req-1" }), eventKey(base));
  assert.equal(tenantIdOf(bare), "");
});

test("an identical repeat gets an occurrence suffix", () => {
  const [first, second] = two(auditRows([base, { ...base }]));
  assert.equal(second.key, `${first.key}~2`);
});

test("a sheet whose event was filtered out is stale", () => {
  const denied: WireAuditEvent = { ...base, outcome: "denied:policy" };
  const all = auditRows([base, denied]);
  const sheet = AUDIT_SHEET_PREFIX + two(all)[1].key;
  assert.equal(isStaleSheet(sheet, all, false), false);

  // The outcome filter keeps only the success event: the open sheet is stale.
  const filtered = auditRows([base]);
  assert.equal(isStaleSheet(sheet, filtered, false), true);
  assert.equal(isStaleSheet(sheet, [], false), true);
  // Not while the refetch is in flight, and never for another page's sheet.
  assert.equal(isStaleSheet(sheet, filtered, true), false);
  assert.equal(isStaleSheet("", filtered, false), false);
  assert.equal(isStaleSheet("user-alice", filtered, false), false);
});

test("events equal but for role, client IP or one attribute get different keys", () => {
  const full: WireAuditEvent = { ...base, role: "admin", clientIp: "10.0.0.1", attributes: { a: 1, nested: { x: "y" } } };
  assert.notEqual(eventKey(full), eventKey({ ...full, role: "operator" }));
  assert.notEqual(eventKey(full), eventKey({ ...full, clientIp: "10.0.0.2" }));
  assert.notEqual(eventKey(full), eventKey({ ...full, attributes: { a: 2, nested: { x: "y" } } }));
  assert.notEqual(eventKey(full), eventKey({ ...full, attributes: { a: 1, nested: { x: "z" } } }));
  assert.notEqual(eventKey(full), eventKey({ ...full, attributes: { a: 1, nested: { x: "y" }, b: true } }));
  assert.notEqual(eventKey(full), eventKey({ ...full, prevHash: "abc" }));

  // So they are distinct rows, not one event and its "repeat".
  const [first, second] = two(auditRows([full, { ...full, role: "operator" }]));
  assert.ok(!second.key.includes("~"));
  assert.notEqual(first.key, second.key);
});

test("the key is the same event's across a refetch and both wire spellings", () => {
  const attributes = { b: [1, { d: 2, c: 3 }], a: "x" };
  const full: WireAuditEvent = { ...base, role: "admin", clientIp: "10.0.0.1", attributes };
  // A refetch delivers an equal object, its attribute keys in any order.
  const refetched: WireAuditEvent = JSON.parse(
    JSON.stringify({ ...full, attributes: { a: "x", b: [1, { c: 3, d: 2 }] } }),
  ) as WireAuditEvent;
  assert.equal(eventKey(refetched), eventKey(full));
  // The desktop transport's spellings name the same event.
  const desktop: WireAuditEvent = { ...bare, role: "admin", requestID: "req-1", tenantID: "acme", clientIP: "10.0.0.1", attributes };
  assert.equal(eventKey(desktop), eventKey(full));
  assert.equal(clientIpOf(desktop), "10.0.0.1");
  assert.equal(clientIpOf(bare), "");
  // A row's key does not feed its own key.
  const [row] = auditRows([full]);
  assert.ok(row !== undefined);
  assert.equal(eventKey(row), row.key);
  // The key is URL-safe as it is.
  assert.equal(encodeURIComponent(row.key), row.key);
});

test("a failed refetch never makes a sheet stale; a successful one without the event does", () => {
  const denied: WireAuditEvent = { ...base, outcome: "denied:policy" };
  const loaded = auditRows([base, denied]);
  const sheet = AUDIT_SHEET_PREFIX + two(loaded)[1].key;

  // Before any load succeeded, and after a failed refetch (the page keeps the
  // last successful rows), the sheet stays.
  assert.equal(isStaleSheet(sheet, null, false), false);
  assert.equal(isStaleSheet(sheet, loaded, false), false);
  assert.equal(selectedRow(sheet, loaded)?.outcome, "denied:policy");

  // A successful refetch that no longer holds the event closes it.
  assert.equal(isStaleSheet(sheet, auditRows([base]), false), true);
});

test("only the latest query's response applies; an older one answering late is dropped", () => {
  // The page hands out generations in order: Apply takes 1, the Clear that
  // follows takes 2.
  let latest = 0;
  const apply = ++latest;
  const clear = ++latest;

  // Apply answers after Clear started: it is not current, so its rows
  // (without the open event) neither replace the list nor close the sheet.
  assert.equal(isCurrentRequest(apply, latest), false);
  assert.equal(isCurrentRequest(clear, latest), true);

  // A later query supersedes Clear in turn.
  const more = ++latest;
  assert.equal(isCurrentRequest(clear, latest), false);
  assert.equal(isCurrentRequest(more, latest), true);
});

test("appending a cursor page keys only its events and keeps the rows already built", () => {
  const denied: WireAuditEvent = { ...base, outcome: "denied:policy" };
  const ops: WireAuditEvent = { ...base, actor: "ops" };
  const keyer = new AuditRowKeyer();
  const first = keyer.reset([base, denied]);
  const appended = keyer.append([base, ops]);

  // The rows of the earlier page are the very same objects: nothing was re-keyed.
  assert.notEqual(appended, first, "each call returns a new array");
  assert.equal(appended.length, 4);
  assert.equal(appended[0], first[0]);
  assert.equal(appended[1], first[1]);
  // The keys equal keying the whole list at once, the occurrence count carried
  // across the page boundary (base repeats on the second page: ~2).
  assert.deepEqual(
    appended.map((r) => r.key),
    auditRows([base, denied, base, ops]).map((r) => r.key),
  );
  assert.equal(appended[2]?.key, `${eventKey(base)}~2`);
});

test("a query's response resets the keyed rows and the occurrence counts", () => {
  const keyer = new AuditRowKeyer();
  keyer.reset([base, base]);
  const replaced = keyer.reset([base]);
  assert.equal(replaced.length, 1);
  assert.equal(replaced[0]?.key, eventKey(base), "no occurrence suffix carried over from the replaced list");
});
