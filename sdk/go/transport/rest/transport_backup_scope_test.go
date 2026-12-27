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

package rest

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRESTBackup_ScopeNeedsCapability: a scoped backup create or restore
// against a server that does not report backupScope (an older server drops
// the tenants and databases selection) is refused with
// *CapabilityUnsupportedError and never sent; against one that does, it is
// sent. A whole-node request is sent without a probe either way.
func TestRESTBackup_ScopeNeedsCapability(t *testing.T) {
	calls := []struct {
		name   string
		scoped bool
		call   func(context.Context, *Transport) error
	}{
		{"create tenants", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d", Tenants: []string{"acme"}})
			return err
		}},
		{"create databases", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d", Databases: []string{"orders"}})
			return err
		}},
		{"restore tenants", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b1", Tenants: []string{"acme"}})
			return err
		}},
		{"restore databases", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b1", Databases: []string{"orders"}})
			return err
		}},
		{"create whole node", false, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d"})
			return err
		}},
	}
	for _, scope := range []bool{false, true} {
		tr, rs, _ := newExtTransport(t)
		var probes, sent atomic.Int32
		rs.handle(func(r *http.Request) bool {
			return r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/capabilities")
		}, func(w http.ResponseWriter, _ *http.Request) {
			probes.Add(1)
			writeJSON(w, map[string]any{"backup": true, "backupScope": scope})
		})
		rs.handle(exactPath(http.MethodPost, "/v1/backups"), func(w http.ResponseWriter, _ *http.Request) {
			sent.Add(1)
			writeJSON(w, map[string]any{"id": "b1"})
		})
		rs.handle(exactPath(http.MethodPost, "/v1/backups/restore"), func(w http.ResponseWriter, _ *http.Request) {
			sent.Add(1)
			writeJSON(w, map[string]any{"backup_id": "b1"})
		})
		for _, tc := range calls {
			probes.Store(0)
			sent.Store(0)
			err := tc.call(context.Background(), tr)
			var unsupported *transport.CapabilityUnsupportedError
			if tc.scoped && !scope {
				if !errors.As(err, &unsupported) || sent.Load() != 0 {
					t.Fatalf("%s without backupScope = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, sent.Load())
				}
				continue
			}
			if err != nil || sent.Load() != 1 {
				t.Fatalf("%s (backupScope=%v) = %v, %d requests sent; want sent once", tc.name, scope, err, sent.Load())
			}
			if !tc.scoped && probes.Load() != 0 {
				t.Fatalf("%s probed capabilities %d times; want none", tc.name, probes.Load())
			}
		}
	}
}
