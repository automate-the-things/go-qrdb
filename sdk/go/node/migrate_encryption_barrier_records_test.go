// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// lockedBuffer is a bytes.Buffer safe for the node's concurrent log writes.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// barrierRecords returns every key in the system barrier's backend that
// reads back through the barrier: the records the barrier itself encrypted,
// whoever wrote them (the seal store, the credential layout, tenants, ...).
func barrierRecords(ctx context.Context, t *testing.T, b *seal.StorageBarrier) []string {
	t.Helper()
	keys, err := b.List(ctx, "")
	require.NoError(t, err)
	var recs []string
	for _, k := range keys {
		if strings.HasPrefix(k, b.RootKeyPath()) {
			continue
		}
		if v, gerr := b.Get(ctx, k); gerr == nil {
			clear(v)
			recs = append(recs, k)
		}
	}
	return recs
}

// TestMigrateEncryption_ReencryptsEveryBarrierRecord pins invariant M3 for
// the standalone system migration: every record the system barrier wrote
// into its backend, not only the seal store's sealstore/ keyspace, is under
// the new key once Node.EnableEncryption returns, so the reopened node reads
// each of them and the credential layout move finds its source marker.
func TestMigrateEncryption_ReencryptsEveryBarrierRecord(t *testing.T) {
	ctx := context.Background()
	const pass = "barrier-records-pass"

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
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	cfg := newCfg(t.TempDir())

	n, err := NewStandaloneNode(ctx, cfg, nil, WithLogger(logger))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.NoError(t, n.credCoreSvc.StoreCredential(ctx, "before-migration", []byte("credential-one")))
	// A live tenant (__sys:tenants/) and a deleted one (its tombstone,
	// __sys:tenants-deleted/): whatever of the tenant service's records the
	// system barrier's backend holds must read back under the new key too.
	tenants := n.Services().Tenant
	_, err = tenants.CreateTenant(ctx, "acme", "Acme Corp", tenant.IsolationPrefix)
	require.NoError(t, err)
	_, err = tenants.CreateTenant(ctx, "gone", "Gone Inc", tenant.IsolationPrefix)
	require.NoError(t, err)
	require.NoError(t, tenants.DeleteTenant(ctx, "gone"))
	_, err = tenants.GetTenant(ctx, "acme")
	require.NoError(t, err)

	before := barrierRecords(ctx, t, n.barrier.Load())
	var outside, tenantRecs []string
	for _, k := range before {
		if !strings.HasPrefix(k, seal.SealStoreDefaultPrefix) {
			outside = append(outside, k)
		}
		if strings.Contains(k, "__sys:tenants") {
			tenantRecs = append(tenantRecs, k)
		}
	}
	require.NotEmpty(t, outside, "the system barrier holds records outside sealstore/ (keys: %v)", before)
	t.Logf("barrier-written records outside sealstore/: %v", outside)
	// The tenant service bound to the barrier writes its metadata through the
	// data plane KV (BuildServices: kvSealBackend over n.KV), not into the
	// system barrier's backend; the sealed-window instance over the seal
	// store never serves tenant CRUD. Should that change, the records must
	// be staged by the migration (sealretire.MigratedRecords): the loop
	// after the migration reads every one of them under the new key.
	t.Logf("tenant service records in the system barrier's backend: %v", tenantRecs)

	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte(pass)),
	}
	require.NoError(t, n.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, opts))
	require.NoError(t, n.Close())

	n2, err := NewStandaloneNode(ctx, newCfg(cfg.Raft.DataDir), nil, WithLogger(logger), WithSealPassphrase([]byte(pass)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n2.Close() })
	require.False(t, n2.IsSealed())

	b2 := n2.barrier.Load()
	for _, k := range before {
		v, gerr := b2.Get(ctx, k)
		require.NoErrorf(t, gerr, "record %q is not readable under the migrated key", k)
		clear(v)
	}
	require.NoError(t, n2.credCoreSvc.StoreCredential(ctx, "after-migration", []byte("credential-two")))
	buf, err := n2.credCoreSvc.RetrieveCredentialBuffer(ctx, "before-migration")
	require.NoError(t, err)
	buf.Destroy()
	_, err = n2.Services().Tenant.GetTenant(ctx, "acme")
	require.NoError(t, err, "a tenant created before the migration is lost after it")
	_, err = n2.Services().Tenant.GetTenant(ctx, "gone")
	require.Error(t, err, "a tenant deleted before the migration is back after it")

	require.NotContains(t, logs.String(), "did not finish", "a credential move or migration stopped after the system migration")
}
