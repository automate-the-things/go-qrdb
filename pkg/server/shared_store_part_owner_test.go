package server

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ownedNode is a node's shared store under an MVCC engine with a lessor,
// and the namespaced lease view of one database over it.
type ownedNode struct {
	stg  storage.Storage
	kv   service.MVCCKVServicer
	host *backend.LocalBackend
	ns   *namespacedLeaseService
}

func newOwnedNode(t *testing.T, ns string) *ownedNode {
	t.Helper()
	stg := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	kv := service.NewMVCCKVService(host, 1)
	return &ownedNode{stg: stg, kv: kv, host: host, ns: newNamespacedLeaseService(service.NewLeaseService(host, 1), kv, ns)}
}

// part is the node's shared store part of tenant t1; its import reloads the
// engine's revision counter and lessor, as a running node's does.
func (n *ownedNode) part() sharedStorePart {
	w := systemWatermark(nil, nil)
	w.Reload = func() error {
		if err := n.host.ReloadRevision(); err != nil {
			return err
		}
		return n.host.ReloadLeases()
	}
	return sharedStorePart{store: n.stg, tenantID: "t1", watermark: w}
}

// ownedLease returns the one lease the database's view owns whose keys
// include key.
func ownedLease(ctx context.Context, t *testing.T, n *ownedNode, key string) *lease.Lease {
	t.Helper()
	ls, err := n.ns.Leases(ctx)
	if err != nil {
		t.Fatalf("Leases: %v", err)
	}
	for _, l := range ls {
		if slices.ContainsFunc(l.Keys, func(k []byte) bool { return string(k) == key }) {
			return l
		}
	}
	return nil
}

// restoreOwned grants a lease through the database's view on a source,
// attaches key a to it, and imports the records read -- under prefixes,
// or the whole tenant when prefixes is nil -- into a target whose own
// leases of that database take the source's lease ids. It returns the
// target.
func restoreOwned(ctx context.Context, t *testing.T, prefixes [][]byte) *ownedNode {
	t.Helper()
	own := tenant.ComposeNamespace("t1", "sales")
	src := newOwnedNode(t, own)
	l, err := src.ns.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := src.kv.PutWithLease(ctx, own+"a", []byte("v"), l.ID); err != nil {
		t.Fatalf("PutWithLease: %v", err)
	}
	var kvs []service.ShardKeyValue
	if prefixes == nil {
		data, err := src.part().ExportSnapshot(ctx)
		if err != nil {
			t.Fatalf("ExportSnapshot: %v", err)
		}
		dst := newOwnedNode(t, own)
		seedTarget(ctx, t, dst, own)
		if err := dst.part().ImportSnapshot(ctx, data); err != nil {
			t.Fatalf("ImportSnapshot: %v", err)
		}
		return dst
	}
	if kvs, err = src.part().ReadPrefixes(ctx, prefixes); err != nil {
		t.Fatalf("ReadPrefixes: %v", err)
	}
	dst := newOwnedNode(t, own)
	seedTarget(ctx, t, dst, own)
	if err := dst.part().WriteKeys(ctx, kvs); err != nil {
		t.Fatalf("WriteKeys: %v", err)
	}
	return dst
}

// seedTarget grants the target's own lease of the database, with the id
// the source's lease has, attached to key b.
func seedTarget(ctx context.Context, t *testing.T, dst *ownedNode, own string) {
	t.Helper()
	l, err := dst.ns.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant on the target: %v", err)
	}
	if _, err := dst.kv.PutWithLease(ctx, own+"b", []byte("t"), l.ID); err != nil {
		t.Fatalf("PutWithLease on the target: %v", err)
	}
}

// checkOwned: the restored lease belongs to its database under its new id,
// the target's own lease of the source's id still does, and the database
// revoking the restored lease deletes its key.
func checkOwned(ctx context.Context, t *testing.T, dst *ownedNode) {
	t.Helper()
	own := tenant.ComposeNamespace("t1", "sales")
	restored := ownedLease(ctx, t, dst, "a")
	if restored == nil {
		t.Fatal("after the restore the database owns no lease of its restored key: the lease lost its ownership record")
	}
	if target := ownedLease(ctx, t, dst, "b"); target == nil || target.ID == restored.ID {
		t.Fatalf("the target's own lease of the database = %+v, want it owned beside the restored lease %d", target, restored.ID)
	}
	if err := dst.ns.Revoke(ctx, restored.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if _, err := dst.kv.GetRevision(ctx, own+"a"); err == nil {
		t.Fatal("the database revoked its restored lease and the key it holds is still there")
	}
	if _, err := dst.kv.GetRevision(ctx, own+"b"); err != nil {
		t.Fatalf("the target's own leased key after the revoke: %v", err)
	}
}

// TestSharedStorePart_RestoredLeaseKeepsItsOwner: a tenant restore carries
// each lease's ownership record and renames it to the id the lease takes on
// the target, so the lease still belongs to its database there (#1777).
func TestSharedStorePart_RestoredLeaseKeepsItsOwner(t *testing.T) {
	ctx := context.Background()
	checkOwned(ctx, t, restoreOwned(ctx, t, nil))
}

// TestSharedStorePart_SelectedLeaseKeepsItsOwner is the database selection:
// the selection's prefixes with the database's ownership-record prefix, as
// the backup provider reads a renaming shard's selection.
func TestSharedStorePart_SelectedLeaseKeepsItsOwner(t *testing.T) {
	ctx := context.Background()
	own := tenant.ComposeNamespace("t1", "sales")
	prefixes := DatabaseSelectionPrefixes(own)
	prefixes = append(prefixes, []byte(service.LeaseOwnerKeyPrefix+own))
	checkOwned(ctx, t, restoreOwned(ctx, t, prefixes))
}

// TestSharedStorePart_LeaseOwnerPrefixIsTheViews: the backup provider
// selects ownership records by the prefix the namespaced lease view writes.
func TestSharedStorePart_LeaseOwnerPrefixIsTheViews(t *testing.T) {
	if service.LeaseOwnerKeyPrefix != leaseOwnerKeyPrefix {
		t.Fatalf("service.LeaseOwnerKeyPrefix = %q, the view writes %q", service.LeaseOwnerKeyPrefix, leaseOwnerKeyPrefix)
	}
	var shard any = sharedStorePart{}
	if lo, ok := shard.(service.StandaloneShardLeaseOwners); !ok || !lo.RenamesLeaseOwners() {
		t.Fatal("the shared store part does not declare that it renames lease ownership records")
	}
}
