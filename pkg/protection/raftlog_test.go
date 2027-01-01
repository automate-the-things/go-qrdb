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

package protection_test

import (
	"bytes"
	"context"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The shards of the fixture's node: the system shard, two of acme's own, and
// the one on acme's own host, whose ID is the system shard's.
const (
	systemShard   = 1
	hostShard     = 1
	homeShard     = 7
	databaseShard = 8
)

// ownShards is acme's shards on this node. before and after run around the
// call-th listing, counted from one. host is the barrier of acme's own Raft
// host, nil while none runs. generation moves on every start and every stop.
type ownShards struct {
	host          *seal.EpochBarrier
	shards        []uint64
	generation    uint64
	calls         int
	before, after func(call int)
}

func (s *ownShards) TenantShards(tenantID string) ([]uint64, *seal.EpochBarrier, uint64) {
	if tenantID != acme {
		return nil, nil, s.generation
	}
	s.calls++
	if s.before != nil {
		s.before(s.calls)
	}
	shards, host, generation := slices.Clone(s.shards), s.host, s.generation
	if s.after != nil {
		s.after(s.calls)
	}
	return shards, host, generation
}

// unkeyedBarrier is an open barrier with the strategy that has no key.
func unkeyedBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, seal.NewNoneStrategy())
	require.NoError(t, err)
	require.NoError(t, b.Initialize(t.Context(), seal.Credentials{}))
	require.True(t, b.EpochBarrier().IsPlaintextMode())
	return b
}

// raftNode is a fixture with a Raft log on disk under root.
type raftNode struct {
	*fixture
	wal    *database.RaftWAL
	shards *ownShards
	root   string
}

// newRaftNode gives a node whose barrier is node a Raft log written through
// it, or in plaintext without one, and acme the shards.
func newRaftNode(t *testing.T, node *seal.StorageBarrier, shards ...uint64) *raftNode {
	t.Helper()
	f := newFixture(t)
	root := t.TempDir()
	cfg := database.RaftWALConfig{Dir: filepath.Join(root, "shared")}
	if node != nil {
		cfg.SystemBarrier = node.EpochBarrier()
		f.reporter.NodeBarrier = node
	}
	wal, err := database.NewRaftWAL(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, wal.Close()) })
	f.reporter.RaftLog = wal
	own := &ownShards{shards: shards}
	f.reporter.RaftShards = own
	return &raftNode{fixture: f, wal: wal, shards: own, root: root}
}

// tenantBarrier is acme's own barrier.
func (n *raftNode) tenantBarrier(t *testing.T) *seal.EpochBarrier {
	t.Helper()
	tb, err := n.registry.GetTenant(acme)
	require.NoError(t, err)
	return tb.Barrier().EpochBarrier()
}

// startHost gives acme a volume and a Raft host of its own, whose log is
// written through acme's barrier, and returns that log.
func (n *raftNode) startHost(t *testing.T) logdb.LogDB {
	t.Helper()
	n.reporter.Tenants = isolated{n.tenants, tenant.IsolationVolume}
	barrier := n.tenantBarrier(t)
	db, err := database.OpenWAL(filepath.Join(n.root, "host"), waldb.WithBarrier(barrier))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	n.listHost(barrier)
	return db
}

// listHost lists acme's own host, whose log is written through barrier.
func (n *raftNode) listHost(barrier *seal.EpochBarrier) {
	n.shards.host = barrier
	n.shards.generation++
}

// stopHost takes acme's own host off the list.
func (n *raftNode) stopHost() {
	n.shards.host = nil
	n.shards.generation++
}

// listShard lists shardID, as the server does when a shard has started.
func (n *raftNode) listShard(shardID uint64) {
	n.shards.shards = append(n.shards.shards, shardID)
	n.shards.generation++
}

// dedicate gives shardID a WAL of its own under acme's barrier.
func (n *raftNode) dedicate(t *testing.T, shardID uint64) {
	t.Helper()
	barrier := n.tenantBarrier(t)
	db, err := database.OpenWAL(filepath.Join(n.root, "dedicated", strconv.FormatUint(shardID, 10)), waldb.WithBarrier(barrier))
	require.NoError(t, err)
	require.NoError(t, n.wal.Multiplex.Register(shardID, db, barrier))
}

// stop takes shardID off the list and then closes its dedicated WAL, in the
// order the server stops a shard.
func (n *raftNode) stop(t *testing.T, shardID uint64) {
	t.Helper()
	n.shards.shards = slices.DeleteFunc(n.shards.shards, func(id uint64) bool { return id == shardID })
	n.shards.generation++
	db, ok := n.wal.Multiplex.Unregister(shardID)
	require.True(t, ok)
	require.NoError(t, db.Close())
}

// restart gives shardID its dedicated WAL back and then lists it again.
func (n *raftNode) restart(t *testing.T, shardID uint64) {
	t.Helper()
	n.dedicate(t, shardID)
	n.listShard(shardID)
}

// raftLog is the Raft-log part of acme's report.
func (n *raftNode) raftLog(ctx context.Context, t *testing.T) *protection.RaftLogProtection {
	t.Helper()
	got, err := n.reporter.TenantStore(ctx, acme)
	require.NoError(t, err)
	return got.RaftLog
}

// readable writes one record to each shard's log and reports whether any of
// them can be read from the disk: what the report must agree with.
func (n *raftNode) readable(t *testing.T, shards ...uint64) bool {
	t.Helper()
	return n.readableIn(t, n.wal.Multiplex, shards...)
}

// readableIn is readable for the shards of the host that db is the log of.
func (n *raftNode) readableIn(t *testing.T, db logdb.LogDB, shards ...uint64) bool {
	t.Helper()
	record := []byte("a record of acme's store")
	for _, shardID := range shards {
		require.NoError(t, db.SaveState([]logdb.Update{{
			ShardID: shardID, ReplicaID: 1,
			State:   logdb.State{Term: 1, Vote: 1, Commit: 1},
			Entries: []logdb.Entry{{Index: 1, Term: 1, Cmd: record}},
		}}))
	}
	found := false
	require.NoError(t, filepath.WalkDir(n.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		data, err := os.ReadFile(path)
		found = found || bytes.Contains(data, record)
		return err
	}))
	return found
}

// TestReporter_RaftLog_PlaintextFormat: a log written without a barrier is not
// encrypted, whatever guards the tenant's store. A tenant with its own store
// and no shard here has no log to report, and a node without a Raft log states
// none.
func TestReporter_RaftLog_PlaintextFormat(t *testing.T) {
	t.Run("node barrier's tenant", func(t *testing.T) {
		n := newRaftNode(t, nil)
		require.Equal(t, database.WALFormatPlaintext, n.wal.Format)
		ctx := n.create(t, tenant.IsolationPrefix)
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
	})
	t.Run("tenant with a keyed barrier", func(t *testing.T) {
		n := newRaftNode(t, nil, homeShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
	})
	t.Run("no shard of the tenant here", func(t *testing.T) {
		n := newRaftNode(t, nil)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Nil(t, n.raftLog(ctx, t))
		n.reporter.RaftShards = nil
		require.Nil(t, n.raftLog(ctx, t))
	})
	t.Run("no Raft log", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.create(t, tenant.IsolationPrefix)
		got, err := f.reporter.TenantStore(ctx, acme)
		require.NoError(t, err)
		require.Nil(t, got.RaftLog)
	})
}

// TestReporter_RaftLog_BarrierFormatUnderNoneIsNotEncrypted: a log written
// through a barrier without a key is readable on the disk, and one such log
// among the tenant's is enough.
func TestReporter_RaftLog_BarrierFormatUnderNoneIsNotEncrypted(t *testing.T) {
	t.Run("node barrier's tenant", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t))
		require.Equal(t, database.WALFormatBarrier, n.wal.Format)
		ctx := n.create(t, tenant.IsolationPrefix)
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
		require.True(t, n.readable(t, systemShard))
	})
	t.Run("own shard in the shared log", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t),
			"the tenant's key does not encrypt the node's log")
		require.True(t, n.readable(t, homeShard))
	})
	t.Run("dedicated log under a tenant barrier without a key", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyNone, nil, "")
		n.dedicate(t, homeShard)
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t),
			"the node's key does not encrypt the tenant's log")
		require.True(t, n.readable(t, homeShard))
	})
	t.Run("one of two logs", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard, databaseShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		n.dedicate(t, homeShard)
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
		require.True(t, n.readable(t, homeShard, databaseShard))
	})
	t.Run("node barrier without a key yet", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t))
		ctx := n.create(t, tenant.IsolationPrefix)
		fresh, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
			seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, seal.NewNoneStrategy())
		require.NoError(t, err)
		n.reporter.NodeBarrier = fresh
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
	})
	t.Run("dedicated log under a barrier without a key yet", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		fresh, err := seal.NewEpochBarrier(seal.DefaultEpochBarrierConfig(1))
		require.NoError(t, err)
		// The WAL refuses such a barrier, so only the route carries it.
		db, err := database.OpenWAL(filepath.Join(n.root, "dedicated"), waldb.WithBarrier(n.node.EpochBarrier()))
		require.NoError(t, err)
		require.NoError(t, n.wal.Multiplex.Register(homeShard, db, fresh))
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
	})
}

// newKeyedRaftNode is a raftNode whose node barrier has a key.
func newKeyedRaftNode(t *testing.T, shards ...uint64) *raftNode {
	t.Helper()
	return newRaftNode(t, sealtest.UnsealedBarrier(t), shards...)
}

// TestReporter_RaftLog_BarrierFormatUnderKeyedBarrier: a log is encrypted when
// every barrier the tenant's shards write through has a key, open or sealed.
// A tenant with its own store and no shard here has no log to report.
func TestReporter_RaftLog_BarrierFormatUnderKeyedBarrier(t *testing.T) {
	encrypted := &protection.RaftLogProtection{Encrypted: true}

	t.Run("node barrier's tenant", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := n.create(t, tenant.IsolationPrefix)
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readable(t, systemShard))
	})
	t.Run("own shard in the shared log", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyNone, nil, "")
		require.Equal(t, encrypted, n.raftLog(ctx, t), "the node's key encrypts the node's log")
		require.False(t, n.readable(t, homeShard))
	})
	t.Run("dedicated log on a node without a key", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		n.dedicate(t, homeShard)
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readable(t, homeShard))
	})
	t.Run("both logs, then sealed", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard, databaseShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		n.dedicate(t, homeShard)
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readable(t, homeShard, databaseShard))
		require.NoError(t, n.tenants.TenantBarrierSeal(ctx, acme))
		require.Equal(t, encrypted, n.raftLog(ctx, t))
	})
	t.Run("no shard of the tenant here", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Nil(t, n.raftLog(ctx, t))
		n.reporter.RaftShards = nil
		require.Nil(t, n.raftLog(ctx, t))
	})
}

// TestReporter_RaftLog_ShardStopsBetweenReads: a shard that stops after it was
// listed loses its dedicated route, and the report never states the shared log
// in its place.
func TestReporter_RaftLog_ShardStopsBetweenReads(t *testing.T) {
	t.Run("last shard, log without a key on a node with one", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyNone, nil, "")
		n.dedicate(t, homeShard)
		n.shards.after = func(call int) {
			if call == 1 {
				n.stop(t, homeShard)
			}
		}
		require.Nil(t, n.raftLog(ctx, t))
	})
	t.Run("one of two shards", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard, databaseShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		n.dedicate(t, homeShard)
		n.dedicate(t, databaseShard)
		n.shards.after = func(call int) {
			if call == 1 {
				n.stop(t, homeShard)
			}
		}
		require.Equal(t, &protection.RaftLogProtection{Encrypted: true}, n.raftLog(ctx, t),
			"the log of the shard that still runs")
	})
	t.Run("started again before the next listing", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyNone, nil, "")
		n.dedicate(t, homeShard)
		n.shards.after = func(call int) {
			if call == 1 {
				n.stop(t, homeShard)
			}
		}
		n.shards.before = func(call int) {
			if call == 2 {
				n.restart(t, homeShard)
			}
		}
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t))
	})
	t.Run("does not settle", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		n.dedicate(t, homeShard)
		n.shards.after = func(int) {
			n.stop(t, homeShard)
			n.restart(t, homeShard)
		}
		require.Nil(t, n.raftLog(ctx, t))
		require.Less(t, n.shards.calls, 10, "the reads are bounded")
	})
}

// TestReporter_RaftLog_TenantHost: the log of a volume tenant's own Raft host
// is written through the tenant's barrier, whatever the node's shared log is
// written through, and is stated on a node without a shared log too. The
// tenant's shards on the shared host count beside it.
func TestReporter_RaftLog_TenantHost(t *testing.T) {
	encrypted := &protection.RaftLogProtection{Encrypted: true}
	plaintext := &protection.RaftLogProtection{}
	withKey := func(t *testing.T, n *raftNode) context.Context {
		t.Helper()
		return n.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
	}
	withoutKey := func(t *testing.T, n *raftNode) context.Context {
		t.Helper()
		return n.createKeyed(t, seal.StrategyNone, nil, "")
	}

	t.Run("key, no shared log", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t))
		ctx := withKey(t, n)
		host := n.startHost(t)
		n.reporter.RaftLog = nil
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readableIn(t, host, hostShard))
	})
	t.Run("key, shared log without one", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t))
		ctx := withKey(t, n)
		host := n.startHost(t)
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readableIn(t, host, hostShard))
	})
	t.Run("no key, no shared log", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := withoutKey(t, n)
		host := n.startHost(t)
		n.reporter.RaftLog = nil
		require.Equal(t, plaintext, n.raftLog(ctx, t))
		require.True(t, n.readableIn(t, host, hostShard))
	})
	t.Run("no key, shared log with one", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := withoutKey(t, n)
		host := n.startHost(t)
		require.Equal(t, plaintext, n.raftLog(ctx, t))
		require.True(t, n.readableIn(t, host, hostShard))
	})
	t.Run("home group in the shared log", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard)
		ctx := withKey(t, n)
		n.startHost(t)
		require.Equal(t, plaintext, n.raftLog(ctx, t), "the home group's log has no key")
		n.dedicate(t, homeShard)
		require.Equal(t, encrypted, n.raftLog(ctx, t))
	})
	t.Run("not known", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := withKey(t, n)
		n.startHost(t)
		n.reporter.RaftLog = nil
		require.Nil(t, n.raftLog(ctx, t), "a shard runs on a shared host whose log is not known")
		n.reporter.RaftLog, n.shards.host, n.shards.shards = n.wal, nil, nil
		require.Nil(t, n.raftLog(ctx, t), "neither host runs a shard of the tenant here")
	})
	t.Run("home group only, log with a key", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := withoutKey(t, n)
		n.reporter.Tenants = isolated{n.tenants, tenant.IsolationVolume}
		require.Equal(t, encrypted, n.raftLog(ctx, t))
		require.False(t, n.readable(t, homeShard))
	})
	t.Run("home group only, log without a key", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t), homeShard)
		ctx := withKey(t, n)
		n.reporter.Tenants = isolated{n.tenants, tenant.IsolationVolume}
		require.Equal(t, plaintext, n.raftLog(ctx, t))
		require.True(t, n.readable(t, homeShard))
	})
}

// TestReporter_RaftLog_HostsReadAsOneState: the shards on the shared host and
// the tenant's own host are judged as they ran together at one moment, when
// either starts or stops during the read.
func TestReporter_RaftLog_HostsReadAsOneState(t *testing.T) {
	// during runs event right after the first listing was taken.
	during := func(n *raftNode, event func()) {
		n.shards.after = func(call int) {
			if call == 1 {
				event()
			}
		}
	}
	// volumeTenant creates acme with a volume, and no host of its own yet.
	volumeTenant := func(t *testing.T, n *raftNode, strategy seal.StrategyID, passphrase []byte) context.Context {
		t.Helper()
		ctx := n.createKeyed(t, strategy, passphrase, "")
		n.reporter.Tenants = isolated{n.tenants, tenant.IsolationVolume}
		return ctx
	}

	t.Run("shard without a key starts, then the host with one", func(t *testing.T) {
		n := newRaftNode(t, unkeyedBarrier(t))
		ctx := volumeTenant(t, n, seal.StrategyPassphrase, []byte(passphrase))
		during(n, func() {
			n.listShard(homeShard)
			n.startHost(t)
		})
		require.Equal(t, &protection.RaftLogProtection{}, n.raftLog(ctx, t),
			"the host's log was never the tenant's only one")
		require.True(t, n.readable(t, homeShard))
	})
	t.Run("home group starts, then the host stops", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := volumeTenant(t, n, seal.StrategyNone, nil)
		n.startHost(t)
		during(n, func() {
			n.listShard(homeShard)
			n.stopHost()
		})
		require.Equal(t, &protection.RaftLogProtection{Encrypted: true}, n.raftLog(ctx, t),
			"the tenant had a running log at every moment")
	})
	t.Run("host stops beside the home group", func(t *testing.T) {
		n := newKeyedRaftNode(t, homeShard)
		ctx := volumeTenant(t, n, seal.StrategyNone, nil)
		n.startHost(t)
		during(n, n.stopHost)
		require.Equal(t, &protection.RaftLogProtection{Encrypted: true}, n.raftLog(ctx, t),
			"the log of the shard that still runs")
	})
	t.Run("the only host stops", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := volumeTenant(t, n, seal.StrategyPassphrase, []byte(passphrase))
		n.startHost(t)
		during(n, n.stopHost)
		require.Nil(t, n.raftLog(ctx, t))
	})
	t.Run("does not settle", func(t *testing.T) {
		n := newKeyedRaftNode(t)
		ctx := volumeTenant(t, n, seal.StrategyPassphrase, []byte(passphrase))
		n.startHost(t)
		host := n.shards.host
		n.shards.after = func(int) {
			n.stopHost()
			n.listHost(host)
		}
		require.Nil(t, n.raftLog(ctx, t))
		require.Less(t, n.shards.calls, 10, "the reads are bounded")
	})
}
