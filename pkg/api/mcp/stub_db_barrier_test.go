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

package mcp

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// stubMCPDBWithBarrier is a database service double with controllable
// barrier methods. It carries no build constraint because its callers span
// tag sets: the barrier tool tests and the secret-argument tests.
type stubMCPDBWithBarrier struct {
	mockDatabaseService
	sealFn          func(ctx context.Context, name string) error
	unsealFn        func(ctx context.Context, name string, creds seal.Credentials) error
	barrierStatusFn func(name string) (*seal.BarrierStatus, error)
}

var _ service.DatabaseServicer = (*stubMCPDBWithBarrier)(nil)

func newStubMCPDBWithBarrier() *stubMCPDBWithBarrier {
	return &stubMCPDBWithBarrier{
		sealFn:   func(_ context.Context, _ string) error { return nil },
		unsealFn: func(_ context.Context, _ string, _ seal.Credentials) error { return nil },
		barrierStatusFn: func(_ string) (*seal.BarrierStatus, error) {
			return &seal.BarrierStatus{
				Sealed:   false,
				Strategy: "software",
			}, nil
		},
	}
}

func (s *stubMCPDBWithBarrier) SealDatabase(ctx context.Context, name string) error {
	return s.sealFn(ctx, name)
}
func (s *stubMCPDBWithBarrier) UnsealDatabase(ctx context.Context, name string, creds seal.Credentials) error {
	return s.unsealFn(ctx, name, creds)
}

// DatabaseBarrierStatus adapts databaseBarrierStatusSeal to the service
// interface, with no cluster seal state.
func (s *stubMCPDBWithBarrier) DatabaseBarrierStatus(ctx context.Context, name string) (*service.DatabaseBarrierStatusInfo, error) {
	st, err := s.databaseBarrierStatusSeal(ctx, name)
	if st == nil {
		return nil, err
	}
	return &service.DatabaseBarrierStatusInfo{BarrierStatus: st}, err
}

func (s *stubMCPDBWithBarrier) databaseBarrierStatusSeal(_ context.Context, name string) (*seal.BarrierStatus, error) {
	return s.barrierStatusFn(name)
}
