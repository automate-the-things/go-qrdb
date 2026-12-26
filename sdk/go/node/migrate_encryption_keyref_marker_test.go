// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
