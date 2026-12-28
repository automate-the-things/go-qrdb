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
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// A standalone node answers through its own client: a shared tenant's store is
// behind the node barrier, and the pool's volume is a plain directory. The node
// runs no Raft log, so the report states none.
func TestProtectionReport_StandaloneNode(t *testing.T) {
	ctx := context.Background()
	n := newSharedTenantNode(ctx, t)
	createDefaultPool(t, n)

	report, err := n.Client().Tenants().TenantProtectionReport(ctx, "acme")
	require.NoError(t, err)
	require.Equal(t, "acme", report.Tenant)
	require.Equal(t, n.nodeID, report.NodeID)
	require.Equal(t, transport.BarrierProtection{
		Scope: "node", Strategy: string(seal.StrategyNone), Custody: "none",
	}, report.Barrier)
	require.Nil(t, report.RaftLog)

	pool, err := n.Client().VolumePools().VolumePoolProtectionReport(ctx, "default")
	require.NoError(t, err)
	require.Equal(t, "default", pool.VolumePool)
	require.Equal(t, n.nodeID, pool.NodeID)
	require.NotNil(t, pool.Encrypted)
	require.False(t, *pool.Encrypted, "a directory pool is not encrypted")

	_, err = n.Client().Tenants().TenantProtectionReport(ctx, "nobody")
	require.Error(t, err)
}

// A clustered node reports on a tenant with a Raft group of its own: the
// tenant's barrier, its credential store and the log its shards write to.
func TestProtectionReport_RaftTenant(t *testing.T) {
	ctx := context.Background()
	cfg := newRaftIsolationConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil,
		WithTenantIsolation(), WithDefaultTenantEntitlements(raftEntitlements()), WithNoSyncWrites())
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme")

	reporter := n.protectionReporter(n.Services())
	require.NotNil(t, reporter)
	require.NotEmpty(t, reporter.RaftShards.TenantShards("acme"), "acme's home shard runs on this node")
	require.Empty(t, reporter.RaftShards.TenantShards("globex"))

	report, err := n.Client().Tenants().TenantProtectionReport(ctx, "acme")
	require.NoError(t, err)
	require.Equal(t, "1", report.NodeID)
	require.Equal(t, transport.BarrierProtection{
		Scope: "tenant/acme", Strategy: "system-barrier", Custody: "platform",
	}, report.Barrier)
	require.NotNil(t, report.RaftLog)
	require.True(t, report.RaftLog.Encrypted, "acme's shards write through acme's own barrier")

	_, err = n.Services().Tenant.CreateTenant(ctx, "globex", "Globex", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)
	shared, err := n.Client().Tenants().TenantProtectionReport(ctx, "globex")
	require.NoError(t, err)
	require.NotNil(t, shared.RaftLog)
	require.False(t, shared.RaftLog.Encrypted, "the shared store is behind the node barrier, which has no key")

	// The disk agrees: only the record of the shared store is legible.
	dirs := []string{cfg.Raft.DataDir, cfg.Storage.VolumePools[0].Path}
	for id, legible := range map[string]bool{"acme": false, "globex": true} {
		store, err := n.Services().StoreResolver.Resolve(ctx, id)
		require.NoError(t, err)
		record := "a record in the store of " + id
		require.NoError(t, store.Put(ctx, "protection-probe", []byte(record)))
		require.Equal(t, legible, onDisk(t, record, dirs...), id)
	}
	require.Equal(t, &transport.CredentialProtection{Backend: "local", Provider: "qrdb", Custody: "platform"}, report.Credentials)
}

// A node without a barrier has nothing to report on, and both reads say so.
func TestProtectionReport_SealingDisabled(t *testing.T) {
	ctx := context.Background()
	cfg := newTenantIsolationConfig(t)
	cfg.Seal.Enabled = false
	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Nil(t, n.protectionReporter(n.Services()))

	var unset *embedded.NilServiceError
	_, err = n.Client().Tenants().TenantProtectionReport(ctx, tenantid.System)
	require.ErrorAs(t, err, &unset)
	_, err = n.Client().VolumePools().VolumePoolProtectionReport(ctx, "default")
	require.ErrorAs(t, err, &unset)
}

// What a node does not run is left unset, never a nil pointer in an interface
// the reporter would call; what it was composed with is handed over.
func TestProtectionReporter_LeavesOutWhatTheNodeDoesNotRun(t *testing.T) {
	ctx := context.Background()
	cfg := newTenantIsolationConfig(t)
	n, err := NewStandaloneNode(ctx, cfg, nil, WithTenantIsolation(), WithVolumeKeyProvider(refusingVolumeKeyProvider{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)

	full := n.protectionReporter(n.Services())
	require.Equal(t, refusingVolumeKeyProvider{}, full.VolumeKeys)
	require.Same(t, n.credCoreSvc, full.Credentials)

	bare := &Node{}
	bare.barrier.Store(n.barrier.Load())
	reporter := bare.protectionReporter(n.Services())
	require.NotNil(t, reporter)
	// Compared with nil as an interface: require.Nil passes a typed nil.
	require.True(t, reporter.Credentials == nil)
	require.True(t, reporter.RaftShards == nil)
	require.True(t, reporter.VolumePools == nil)
	require.True(t, reporter.VolumeProviders == nil)
	require.True(t, reporter.VolumeKeys == nil)
	report, err := reporter.TenantStore(ctx, "acme")
	require.NoError(t, err)
	require.Nil(t, report.Credentials)
	require.Nil(t, report.RaftLog)
}

// onDisk reports whether any file under dirs holds record in the clear.
func onDisk(t *testing.T, record string, dirs ...string) bool {
	t.Helper()
	found := false
	for _, dir := range dirs {
		require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || !entry.Type().IsRegular() {
				return err
			}
			data, err := os.ReadFile(path)
			found = found || bytes.Contains(data, []byte(record))
			return err
		}))
	}
	return found
}

// listedShards answers SnapshotShards with fixed values.
type listedShards struct {
	shards []server.SnapshotShard
	err    error
}

func (l listedShards) SnapshotShards(string) ([]server.SnapshotShard, error) { return l.shards, l.err }

// A list that is not complete is no list: a report that judged the log by part
// of a tenant's shards could call it encrypted wrongly.
func TestLocalTenantShards_NoneWhenTheListIsIncomplete(t *testing.T) {
	shards := []server.SnapshotShard{{ShardID: 7}, {ShardID: 9}}
	require.Equal(t, []uint64{7, 9}, localTenantShards{listedShards{shards: shards}}.TenantShards("acme"))
	require.Empty(t, localTenantShards{listedShards{shards: shards, err: errors.New("shard 11 not listed")}}.TenantShards("acme"))
}
