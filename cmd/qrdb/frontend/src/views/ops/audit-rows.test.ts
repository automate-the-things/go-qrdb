// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// Unit tests for the audit page's row keys and stale-sheet rule (#1824).
// Run with `npm run test:unit` (node --test).

import { test } from "node:test";
import assert from "node:assert/strict";
import { AUDIT_SHEET_PREFIX, auditRows, eventKey, isStaleSheet, requestIdOf, selectedRow, tenantIdOf } from "./audit-rows.ts";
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
