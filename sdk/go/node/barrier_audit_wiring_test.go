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

package node

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The SDK node's system barrier and every tenant barrier its registry builds
// record their events on the caller's trail. A tenant barrier's events are
// platform events: the system tenant's, naming the tenant's barrier.
func TestBuildNodeSealSubsystem_BarriersRecordOnTheCallersTrail(t *testing.T) {
	ctx := context.Background()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = string(seal.StrategyNone)
	cfg.Seal.RootKeyPath = "root-key"
	trail := audit.NewRingBuffer(32)

	sub, err := buildNodeSealSubsystem(ctx, cfg, t.TempDir(), slog.Default(), nil, server.CryptoOptions{AuditLogger: trail})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.close() })
	if err := sub.barrier.Initialize(ctx, seal.Credentials{}); err != nil && !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatal(err)
	}
	if _, err := sub.barrierRegistry.RegisterTenant(ctx, "acme", seal.NewMemoryBackend(), seal.BarrierConfig{}, seal.NewNoneStrategy()); err != nil {
		t.Fatal(err)
	}
	if err := sub.barrierRegistry.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, ev := range trail.Snapshot() {
		if ev.Resource == seal.BarrierAuditResource {
			name, _ := ev.Attributes["barrier"].(string)
			seen[ev.TenantID+"|"+name] = true
		}
	}
	if !seen[tenantid.System+"|system"] || !seen[tenantid.System+"|tenant:acme"] {
		t.Fatalf("barrier records = %v, want the system barrier's and acme's, both on the platform trail", seen)
	}
}
