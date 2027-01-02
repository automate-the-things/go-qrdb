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

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestMVCCConcurrency_StalledAuditInstanceAppend_VerifySeesConsistentChain:
// an OpVerifiableLog AuditAppend advances the tenant chain's in-memory head
// before its batch publishes, as OpAuditAppend does, so it takes the
// exclusive apply path: a verify beside its stalled commit sees the chain as
// it was before the append, never the new head over the old snapshot.
func TestMVCCConcurrency_StalledAuditInstanceAppend_VerifySeesConsistentChain(t *testing.T) {
	fs := newWALStallFS()
	s := NewMVCCStateMachine(&pebble.Options{FS: fs})
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), t.TempDir(), make(chan struct{})); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	appendEntry := func(idx uint64, action string) sm.Entry {
		ev := audit.AuditEvent{
			TenantID:  "acme",
			Resource:  "barrier",
			Action:    action,
			Actor:     "operator",
			Timestamp: time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC),
		}
		body, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		return sm.Entry{Index: idx, Cmd: mustEncode(protocol.EncodeVerifiableLogAuditAppend(vlog.AuditLogID("acme"), [][]byte{body}))}
	}
	applyMVCCEntries(t, s, []sm.Entry{appendEntry(1, "unseal")})

	read := func() string {
		res, err := s.Lookup(context.Background(), audit.VerifyRequest{TenantID: "acme"})
		if err != nil {
			return "verify: " + err.Error()
		}
		report, ok := res.(*audit.ChainContinuityReport)
		if !ok {
			return fmt.Sprintf("verify result %T", res)
		}
		return fmt.Sprintf("verified %t, records %d, head %d, reason %q", report.Verified, report.Records, report.Head, report.Reason)
	}

	got := readBesideExclusiveBatch(t, s, fs, []sm.Entry{appendEntry(2, "seal")}, read)
	want := read()
	if got != want {
		t.Errorf("verify beside the audit-instance append = %s, want %s", got, want)
	}
	if want != `verified true, records 2, head 2, reason ""` {
		t.Errorf("verify after the audit-instance append = %s, want a verified two-record chain", want)
	}
}

// TestMVCC_AuditInstanceAppendOverALegacyLog_KeepsTheTrail: a tenant whose
// system/audit log predates the audit instance keeps accepting replicated
// audit events once VerifiableLogAudit is on. Each event extends the linear
// chain, which verifies, and the legacy log stays a named log.
func TestMVCC_AuditInstanceAppendOverALegacyLog_KeepsTheTrail(t *testing.T) {
	s := NewMVCCStateMachine(nil)
	s.SetLogs(vlog.NewChain())
	if _, err := s.Open(context.Background(), t.TempDir(), make(chan struct{})); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	id := vlog.AuditLogID("acme")
	desc := vlog.Descriptor{Origin: "db.example.com/acme/system/audit", Hash: vlog.HashSHA256, VerifierKeys: []string{"key-1"}}
	event := func(action string) []byte {
		body, err := json.Marshal(audit.AuditEvent{
			TenantID:  "acme",
			Resource:  "barrier",
			Action:    action,
			Actor:     "operator",
			Timestamp: time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC),
		})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	cmds := [][]byte{
		mustEncode(protocol.EncodeVerifiableLogCreate(id, desc)),
		mustEncode(protocol.EncodeVerifiableLogAppend(id, [][]byte{[]byte("own-0")})),
		mustEncode(protocol.EncodeVerifiableLogAuditAppend(id, [][]byte{event("unseal")})),
		mustEncode(protocol.EncodeVerifiableLogAuditAppend(id, [][]byte{event("seal")})),
		mustEncode(protocol.EncodeVerifiableLogAppend(id, [][]byte{[]byte("own-1")})),
	}
	entries := make([]sm.Entry, len(cmds))
	for i, cmd := range cmds {
		entries[i] = sm.Entry{Index: uint64(i + 1), Cmd: cmd}
	}
	for i, r := range applyMVCCEntries(t, s, entries) {
		if msg, ok := protocol.DecodeAppError(r.Data); ok {
			t.Fatalf("command %d refused: %s", i, msg)
		}
	}

	res, err := s.Lookup(context.Background(), audit.VerifyRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	report, ok := res.(*audit.ChainContinuityReport)
	if !ok || !report.Verified || report.Records != 2 || report.Head != 2 {
		t.Fatalf("verify = %+v, want a verified two-record chain", res)
	}
}
