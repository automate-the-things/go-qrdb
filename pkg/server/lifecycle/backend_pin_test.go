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

package lifecycle_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The sealed-window graph hands the composer's backend PIN receiver and its
// compliance trail to the barrier service.
func TestBuildSealServicesOnly_HandsTheBackendPinReceiverToTheBarrier(t *testing.T) {
	barrier, registry, credSvc := newTestBarrier(t)
	trail := audit.NewRingBuffer(4)
	calls := 0
	node, err := lifecycle.BuildSealServicesOnly(context.Background(), lifecycle.Infra{
		DataDir:           t.TempDir(),
		SealBarrier:       barrier,
		BarrierRegistry:   registry,
		CredentialCoreSvc: credSvc,
		AuditLogger:       trail,
		Logger:            slog.Default(),
		BackendPinReceiver: func(context.Context, []byte) error {
			calls++
			return nil
		},
	})
	if err != nil {
		t.Fatalf("BuildSealServicesOnly: %v", err)
	}
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	if err := service.UnsealWithBackendPin(context.Background(), node.Barrier, nil, []byte("backend-pin")); err != nil {
		t.Fatalf("UnsealWithBackendPin on an open barrier: %v", err)
	}
	if calls != 1 || len(trail.Snapshot()) != 1 {
		t.Fatalf("receiver calls = %d, audit records = %d; want 1 and 1", calls, len(trail.Snapshot()))
	}
}
