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

package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestSORefusals_RoundTripTyped: the server's separation-of-duties refusals
// reach the client as the typed errors sdk/go re-exports, the conflict's
// tenant included (go-qrdb#1129).
func TestSORefusals_RoundTripTyped(t *testing.T) {
	cases := []struct {
		name string
		err  error
		is   func(*testing.T, error)
	}{
		{"required", &auth.SORoleRequiredError{}, func(t *testing.T, err error) {
			var e *auth.SORoleRequiredError
			if !errors.As(err, &e) {
				t.Fatalf("Health error = %T %v, want *SORoleRequiredError", err, err)
			}
		}},
		{"conflict", &auth.SORoleConflictError{TenantID: "t1"}, func(t *testing.T, err error) {
			var e *auth.SORoleConflictError
			if !errors.As(err, &e) || e.TenantID != "t1" {
				t.Fatalf("Health error = %T %v, want *SORoleConflictError for tenant t1", err, err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			adminSvc := newMockAdminService()
			adminSvc.healthErr = tc.err
			addr, stopSrv := startGRPCTestServer(t, newMockKVService(), adminSvc)
			defer stopSrv()
			tr, err := New(transport.WithAddress(addr), sharedGRPCClientTLSOption())
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer tr.Close()
			if err := tr.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			_, err = tr.Health(context.Background())
			tc.is(t, err)
		})
	}
}
