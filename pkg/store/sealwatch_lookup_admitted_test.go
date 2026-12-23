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
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestPebbleStateMachine_LookupAdmittedAcrossGateCloseFinishes: an audit
// lookup admitted before the gate closes reads through its admission and
// returns its rows in the drain; a lookup started after the close is refused.
func TestPebbleStateMachine_LookupAdmittedAcrossGateCloseFinishes(t *testing.T) {
	queries := []struct {
		name  string
		query interface{}
		check func(t *testing.T, res interface{})
	}{
		{"audit.QueryRequest", audit.QueryRequest{TenantID: "acme", Filter: audit.Filter{Limit: 100}}, func(t *testing.T, res interface{}) {
			page, ok := res.(*audit.Page)
			if !ok {
				t.Fatalf("Lookup result = %T, want *audit.Page", res)
			}
			if len(page.Events) != 1 {
				t.Fatalf("got %d events in the drain, want 1", len(page.Events))
			}
		}},
		{"audit.VerifyRequest", audit.VerifyRequest{TenantID: "acme"}, func(*testing.T, interface{}) {}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			var gate quiesce.Gate
			fs := &heldWALFS{FS: vfs.NewMem(), gate: &gate}
			s := NewPebbleStateMachine(&pebble.Options{FS: fs})
			s.SetLogs(vlog.NewChain())
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			defer gate.Reopen()
			applyExtEntries(t, s, []sm.Entry{{Index: 1, Cmd: auditAppendCmd(t, "acme", auditEvent("acme"))}})

			var closed bool
			lookupAdmittedHook = func() {
				closed = true
				gate.Close()
			}
			defer func() { lookupAdmittedHook = nil }()

			res, err := s.Lookup(context.Background(), q.query)
			if !closed {
				t.Fatal("Lookup never reached the admitted hook")
			}
			if err != nil {
				t.Fatalf("Lookup admitted before the close = %v; want it to finish in the drain", err)
			}
			q.check(t, res)
			if err := gate.Drain(10 * time.Second); err != nil {
				t.Fatalf("Drain after the admitted lookup finished: %v", err)
			}

			lookupAdmittedHook = nil
			var sealed *pebbleStorage.SealedError
			if _, err := s.Lookup(context.Background(), q.query); !errors.As(err, &sealed) {
				t.Fatalf("Lookup after the close = %v; want a *SealedError", err)
			}
		})
	}
}
