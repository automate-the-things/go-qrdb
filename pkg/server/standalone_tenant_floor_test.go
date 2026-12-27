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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// compacted reports whether err refuses a read at a compacted revision.
func compacted(err error) bool {
	var c *service.RevisionCompactedError
	return errors.As(err, &c)
}

// barrierUnit is the unit of a barrier tenant, whose databases sit in the
// node's shared store, and the provider of a node that holds it in stg.
// release, when set, runs as the provider lets go of its write fence.
func barrierUnit(stg storage.Storage, release func()) (service.BackupUnit, *service.LocalUnitProvider) {
	unit := service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: "acme", SharedStore: true}
	fence := service.BackupFenceFunc(func(context.Context) (func(), error) {
		if release == nil {
			return func() {}, nil
		}
		return release, nil
	})
	return unit, service.NewLocalUnitProvider(fence, func(context.Context, []service.BackupUnit) ([]service.StandaloneUnitSource, error) {
		return []service.StandaloneUnitSource{{Unit: unit, Store: stg}}, nil
	}, "")
}

// leasedOver opens an engine with a lessor over stg, as the node does.
func leasedOver(t *testing.T, stg storage.Storage) (service.MVCCKVServicer, service.LeaseServicer, *lease.Lessor) {
	t.Helper()
	lr := lease.NewLessor()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lr))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	return service.NewMVCCKVService(host, 1), service.NewLeaseService(host, 1), lr
}

// compactPrefix compacts prefix at rev.
func compactPrefix(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, prefix string, rev int64) {
	t.Helper()
	c, ok := kv.(service.PrefixCompactor)
	if !ok {
		t.Fatal("the MVCC service does not compact a prefix")
	}
	if err := c.CompactPrefix(ctx, prefix, rev); err != nil {
		t.Fatalf("CompactPrefix at %d: %v", rev, err)
	}
}

// writeAndCompact puts three revisions of key and compacts prefix at the
// second; it returns the revisions.
func writeAndCompact(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, prefix, key string) []int64 {
	t.Helper()
	var revs []int64
	for _, v := range []string{"v1", "v2", "v3"} {
		got, err := kv.PutWithLease(ctx, key, []byte(v), 0)
		if err != nil {
			t.Fatalf("Put %s: %v", v, err)
		}
		revs = append(revs, got.ModRevision)
	}
	compactPrefix(ctx, t, kv, prefix, revs[1])
	return revs
}

// checkFloorRestored: the target refuses a read at or below the floor the
// source had at the pin and serves the value above it.
func checkFloorRestored(ctx context.Context, t *testing.T, kv service.MVCCKVServicer, key string, revs []int64) {
	t.Helper()
	for _, rev := range revs[:2] {
		if _, err := kv.GetAtRevision(ctx, key, rev); !compacted(err) {
			t.Fatalf("the target's read at %d, not above the restored floor = %v, want a compacted-revision error", rev, err)
		}
	}
	got, err := kv.GetAtRevision(ctx, key, revs[2])
	if err != nil || string(got.Value) != "v3" {
		t.Fatalf("read at the pinned revision %d = %v, %v; want v3", revs[2], got, err)
	}
}

// TestStandaloneBackup_TenantUnitFloorsHoldDuringExport: a barrier tenant's
// unit and a volume tenant's unit export the compaction floor over their
// prefixes with the pinned state, and a compaction of the source after the
// pin changes nothing in it; the restore takes the floor up on the target, so
// no read below it answers there.
func TestStandaloneBackup_TenantUnitFloorsHoldDuringExport(t *testing.T) {
	ctx := context.Background()

	t.Run("barrier", func(t *testing.T) {
		srcStore, dstStore := memory.NewStorage(), memory.NewStorage()
		ns := tenant.ComposeNamespace("acme", "sales")
		key := ns + "k"
		kv, _, _ := leasedOver(t, srcStore)
		revs := writeAndCompact(ctx, t, kv, ns, key)

		unit, src := barrierUnit(srcStore, func() { compactPrefix(ctx, t, kv, ns, revs[2]) })
		capture, err := src.Capture(ctx, []service.BackupUnit{unit})
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		if _, err := kv.GetAtRevision(ctx, key, revs[2]); !compacted(err) {
			t.Fatalf("the source's read at %d = %v; want it compacted after the pin", revs[2], err)
		}

		_, dst := barrierUnit(dstStore, nil)
		if err := dst.RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
			t.Fatalf("RestoreUnit: %v", err)
		}
		restored, _, _ := leasedOver(t, dstStore)
		checkFloorRestored(ctx, t, restored, key, revs)
	})

	t.Run("volume", func(t *testing.T) {
		_, hosts, svcs := shardUnitRegistry(t, "acme", "fresh")
		prefix := tenant.ComposeNamespace("acme", tenant.DefaultDatabase)
		key := prefix + "k"
		revs := writeAndCompact(ctx, t, svcs["acme"].MVCC, prefix, key)

		pin, err := NewTenantShardUnit(hosts, "acme").PinExport(ctx, true)
		if err != nil {
			t.Fatalf("PinExport: %v", err)
		}
		defer func() { _ = pin.Close() }()
		compactPrefix(ctx, t, svcs["acme"].MVCC, prefix, revs[2])
		data, err := pin.ExportSnapshot(ctx)
		if err != nil {
			t.Fatalf("ExportSnapshot: %v", err)
		}

		if err := NewTenantShardUnit(hosts, "fresh").ImportSnapshot(ctx, data); err != nil {
			t.Fatalf("ImportSnapshot: %v", err)
		}
		if _, err := getWhenReadable(ctx, t, svcs["fresh"].KV.Get, key); err != nil {
			t.Fatalf("restored key: %v", err)
		}
		checkFloorRestored(ctx, t, svcs["fresh"].MVCC, key, revs)
	})
}

// TestStandaloneBackup_BarrierTenantLessorGrantsAndRevokes: a barrier
// tenant's key bound to a lease travels with its tenant unit; the target's
// lessor holds the lease after the restore and revoking it deletes the key.
func TestStandaloneBackup_BarrierTenantLessorGrantsAndRevokes(t *testing.T) {
	ctx := context.Background()
	srcStore, dstStore := memory.NewStorage(), memory.NewStorage()
	key := tenant.ComposeNamespace("acme", "sales") + "k"
	kv, leases, _ := leasedOver(t, srcStore)
	l, err := leases.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := kv.PutWithLease(ctx, key, []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	unit, src := barrierUnit(srcStore, nil)
	capture, err := src.Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	_, dst := barrierUnit(dstStore, nil)
	if err := dst.RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}
	dstKV, dstLeases, lr := leasedOver(t, dstStore)
	if _, err := dstKV.GetRevision(ctx, key); err != nil {
		t.Fatalf("the restored key: %v", err)
	}
	bound := lr.LeaseOf([]byte(key))
	if bound == lease.NoLease {
		t.Fatal("the restored barrier tenant key is bound to no lease")
	}
	if _, err := lr.TimeToLive(bound); err != nil {
		t.Fatalf("the target's lessor does not hold the restored lease %d: %v", bound, err)
	}
	if err := dstLeases.Revoke(ctx, bound); err != nil {
		t.Fatalf("Revoke(%d): %v", bound, err)
	}
	var nf *service.KeyNotFoundError
	if _, err := dstKV.GetRevision(ctx, key); !errors.As(err, &nf) {
		t.Fatalf("GetRevision after the revoke = %v, want key not found", err)
	}
}
