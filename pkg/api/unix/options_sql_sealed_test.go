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

package unix

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// stubSQLService is a minimal service.SQLServicer used to verify the
// WithSQLService option and its Start-time registration.
type stubSQLService struct{}

func (stubSQLService) Execute(_ context.Context, _, _ string) (*service.SQLQueryResult, error) {
	return &service.SQLQueryResult{}, nil
}

var _ service.SQLServicer = stubSQLService{}

// fakeSealedProbe is a deterministic sealedWindowProbe test double.
type fakeSealedProbe struct {
	sealed, enrollment bool
	sealedwindow.Admission
}

func (f *fakeSealedProbe) EnrollmentOpen(context.Context) bool { return f.enrollment }

func (f *fakeSealedProbe) IsSealed() bool { return f.sealed }

func TestWithSQLService_NonNil(t *testing.T) {
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-sql-nn.sock",
		WithSQLService(stubSQLService{}),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.sqlSvc == nil {
		t.Fatal("expected non-nil sqlSvc after WithSQLService")
	}
}

// TestStart_WithSQLService_Registered exercises the non-nil sqlSvc branch in
// Start so that SQLQuery is reachable over the Unix socket the same way it
// is over REST and TCP gRPC.
func TestStart_WithSQLService_Registered(t *testing.T) {
	socketPath := tempSocketPath(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithSQLService(stubSQLService{}),
		WithTLS(selfSignedTLSConfig(t)))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	if srv.Addr() == "" {
		t.Fatal("expected non-empty Addr after Start")
	}
}

func TestWithSealedWindowProbe_NonNil(t *testing.T) {
	probe := &fakeSealedProbe{sealed: true}
	srv := NewServer(newMockKVService(), &mockAdminService{}, "/tmp/test-sealed-nn.sock",
		WithSealedWindowProbe(probe),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.sealedWindowProbe == nil {
		t.Fatal("expected non-nil sealedWindowProbe after WithSealedWindowProbe")
	}
}

// TestStart_WithSealedWindowProbe_Registered exercises the non-nil
// sealedWindowProbe branch in Start so the interceptors are installed
// without crashing the server.
func TestStart_WithSealedWindowProbe_Registered(t *testing.T) {
	socketPath := tempSocketPath(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithSealedWindowProbe(&fakeSealedProbe{sealed: false}),
		WithTLS(selfSignedTLSConfig(t)))

	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	if srv.Addr() == "" {
		t.Fatal("expected non-empty Addr after Start")
	}
}
