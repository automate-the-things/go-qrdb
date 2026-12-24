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

package server

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// newSQLServiceFn seam (qrdb_sql build tag)
// ---------------------------------------------------------------------------

// saveNewSQLServiceFn snapshots the qrdb_sql seam and returns a restore
// function, mirroring saveSQLFns for the wire-protocol seams.
func saveNewSQLServiceFn() func() {
	orig := newSQLServiceFn
	return func() { newSQLServiceFn = orig }
}

// stubSQLService satisfies service.SQLServicer for seam tests.
type stubSQLService struct{}

func (s *stubSQLService) Execute(_ context.Context, _, _ string) (*service.SQLQueryResult, error) {
	return &service.SQLQueryResult{}, nil
}

var _ service.SQLServicer = (*stubSQLService)(nil)

func TestNewSQLServiceFn_CalledPerTransport(t *testing.T) {
	tests := []struct {
		name      string
		rest      bool
		grpc      bool
		wantCalls int64
	}{
		{name: "rest only", rest: true, grpc: false, wantCalls: 1},
		{name: "grpc only", rest: false, grpc: true, wantCalls: 1},
		{name: "rest and grpc", rest: true, grpc: true, wantCalls: 2},
		{name: "no transports", rest: false, grpc: false, wantCalls: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			restore := saveNewSQLServiceFn()
			defer restore()

			var calls atomic.Int64
			newSQLServiceFn = func(_ *Server) service.SQLServicer {
				calls.Add(1)
				return &stubSQLService{}
			}

			cfg := testConfig(t, tc.rest, tc.grpc)
			srv := New(cfg, newMockKVService(), &mockAdminService{},
				WithCeremonyCA(testServerCA),
				WithDatabaseService(&stubDatabaseService{}))

			if err := srv.Start(); err != nil {
				t.Fatalf("Start failed: %v", err)
			}
			defer srv.Stop()

			if got := calls.Load(); got != tc.wantCalls {
				t.Fatalf("expected newSQLServiceFn to be called %d time(s), got %d", tc.wantCalls, got)
			}
		})
	}
}

func TestNewSQLServiceFn_NilFn(t *testing.T) {
	restore := saveNewSQLServiceFn()
	defer restore()

	newSQLServiceFn = nil

	cfg := testConfig(t, true, true)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithDatabaseService(&stubDatabaseService{}))

	// Should not panic and should succeed: the SQL service is simply
	// absent and each transport surfaces its nil-service error.
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()
}

func TestNewSQLServiceFn_NotCalledWithoutDatabaseService(t *testing.T) {
	restore := saveNewSQLServiceFn()
	defer restore()

	var calls atomic.Int64
	newSQLServiceFn = func(_ *Server) service.SQLServicer {
		calls.Add(1)
		return &stubSQLService{}
	}

	cfg := testConfig(t, true, true)
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	if got := calls.Load(); got != 0 {
		t.Fatalf("expected newSQLServiceFn not to be called without a database service, got %d call(s)", got)
	}
}
