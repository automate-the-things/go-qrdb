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

package server

import (
	"context"
	"testing"
)

// raftKeepAliveRenewals is how many renewals the keep-alive tests issue. Any
// one of them going through the log moves the applied index.
const raftKeepAliveRenewals = 32

// startLeaseShard starts a database's own Raft group through the factory and
// returns its services with a granted lease.
func startLeaseShard(t *testing.T) (*RaftBackendFactory, *DatabaseServices, int64) {
	t.Helper()
	f, reg, src := newRaftFactory(t)
	root, _ := registerVolumeTenant(t, reg, "tl")
	src.add("tl", "leases", 1000, root)
	svcs, err := f.Services(context.Background(), "tl", "leases")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	l, err := svcs.Lease.Grant(context.Background(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	return f, svcs, l.ID
}

// appliedIndex returns the shard's applied index once every entry committed
// before the call is applied: the linearizable read returns only after the
// applied index reaches its read index.
func appliedIndex(t *testing.T, f *RaftBackendFactory, svcs *DatabaseServices, leaseID int64) uint64 {
	t.Helper()
	if _, err := svcs.Lease.TimeToLive(context.Background(), leaseID); err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	info, err := f.host.ShardInfo(svcs.ShardID)
	if err != nil {
		t.Fatalf("ShardInfo(%d): %v", svcs.ShardID, err)
	}
	return info.LastApplied
}

// TestRaftBackendFactory_LeaseKeepAliveAppendsNoLogEntry pins the property
// the keep-alive latency rests on, on a real Raft group: the leader answers a
// renewal from memory behind a quorum read, so a renewal waits on no log
// append, fsync or apply. Were renewals proposed, each would add an entry and
// the applied index would move.
func TestRaftBackendFactory_LeaseKeepAliveAppendsNoLogEntry(t *testing.T) {
	f, svcs, leaseID := startLeaseShard(t)
	ctx := context.Background()

	before := appliedIndex(t, f, svcs, leaseID)
	for i := range raftKeepAliveRenewals {
		l, err := svcs.Lease.KeepAlive(ctx, leaseID)
		if err != nil {
			t.Fatalf("KeepAlive %d: %v", i, err)
		}
		if l.ID != leaseID {
			t.Fatalf("KeepAlive %d renewed lease %d, want %d", i, l.ID, leaseID)
		}
	}
	if after := appliedIndex(t, f, svcs, leaseID); after != before {
		t.Fatalf("applied index moved %d -> %d across %d renewals: a renewal went through the log",
			before, after, raftKeepAliveRenewals)
	}
}

// TestRaftBackendFactory_AppliedIndexCountsProposals is the control for the
// test above: the same instrument sees a proposal, so an unmoved applied
// index there means no entry, not a blind reading.
func TestRaftBackendFactory_AppliedIndexCountsProposals(t *testing.T) {
	f, svcs, leaseID := startLeaseShard(t)
	ctx := context.Background()

	before := appliedIndex(t, f, svcs, leaseID)
	for i := range raftKeepAliveRenewals {
		if err := svcs.KV.Put(ctx, "k", []byte{byte(i)}); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if after := appliedIndex(t, f, svcs, leaseID); after < before+raftKeepAliveRenewals {
		t.Fatalf("applied index moved %d -> %d across %d proposals, want at least %d entries",
			before, after, raftKeepAliveRenewals, raftKeepAliveRenewals)
	}
}
