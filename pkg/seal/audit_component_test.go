// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package seal

import "testing"

// TestStorageBarrier_AuditRecordsComponentEvents: a component built over the
// barrier records its security events on the barrier's audit log, against the
// barrier's root key path.
func TestStorageBarrier_AuditRecordsComponentEvents(t *testing.T) {
	logger := &mockAuditLogger{}
	b := &StorageBarrier{config: BarrierConfig{RootKeyPath: "tenants/acme/seal/root-key", AuditLogger: logger}}
	b.Audit("holder-record-conflict", "deny", map[string]string{"username": "alice"})
	events := logger.Events()
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1", len(events))
	}
	e := events[0]
	if e.Action != "holder-record-conflict" || e.Outcome != "deny" || e.Resource != "barrier" ||
		e.ResourceID != "tenants/acme/seal/root-key" || e.Details["username"] != "alice" {
		t.Fatalf("event = %+v", e)
	}
}

// TestStorageBarrier_AuditWithoutLoggerIsANoOp: a barrier with no audit
// logger drops the event without failing.
func TestStorageBarrier_AuditWithoutLoggerIsANoOp(t *testing.T) {
	b := &StorageBarrier{config: BarrierConfig{RootKeyPath: "root-key"}}
	b.Audit("holder-record-conflict", "deny", nil)
}
