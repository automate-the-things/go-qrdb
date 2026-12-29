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
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyRefMarkerKey is a tenant barrier key-reference marker's key in the
// system barrier (pkg/tenant's barrierKeyRefMarkerPrefix + tenant ID).
const keyRefMarkerKey = "__sys:tenants-barrier-key-ref/acme"

// TestNode_EnableEncryption_KeyRefMarkersSurvive: the tenant barrier
// key-reference markers are re-encrypted by an embedded none -> passphrase
// enable-encryption with the seal store, and read back after the migration
// and after a restart.
func TestNode_EnableEncryption_KeyRefMarkersSurvive(t *testing.T) {
	ctx := context.Background()
	newCfg := func(dataDir string) *qrdbconfig.Config {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test; see testhelpers_test.go
		cfg.Raft.DataDir = dataDir
		cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
		cfg.Seal.Enabled = true
		cfg.Seal.Strategy = "none"
		cfg.Protocols.REST = false
		cfg.Protocols.GRPC = false
		cfg.Protocols.QUIC = false
		cfg.Protocols.Unix = false
		cfg.Protocols.MCP = false
		return cfg
	}
	cfg := newCfg(t.TempDir())
	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	marker := []byte(`{"strategy_id":"test-kms","key_ref":"kms://owner-key"}`)
	require.NoError(t, n.barrier.Load().Put(ctx, keyRefMarkerKey, marker))

	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(context.Background(), []byte("enable-enc-pass")),
	}
	require.NoError(t, n.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, opts))
	got, err := n.barrier.Load().Get(ctx, keyRefMarkerKey)
	require.NoError(t, err, "marker after migration")
	require.Equal(t, marker, got)
	require.NoError(t, n.Close())

	n2, err := NewStandaloneNode(ctx, newCfg(cfg.Raft.DataDir), nil, WithSealPassphrase([]byte("enable-enc-pass")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n2.Close() })
	got, err = n2.barrier.Load().Get(ctx, keyRefMarkerKey)
	require.NoError(t, err, "marker after restart")
	require.Equal(t, marker, got)
}
