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

//go:build integration

package integration_test

// TestTenantStoreWatch proves the watch a layer above opens on one tenant's
// own store, given only a sdk.TenantStoreResolver and the tenant's ID: on a
// standalone node, and on a three-member cluster where the changes are made on
// one member and watched on another. A shared and a barrier-isolated tenant
// are covered in both modes, a raft-isolated one on the cluster only: a
// standalone node refuses to create one (homeCase.raftOnly).
//
//   - A put, a compare-and-swap, a guarded batch and a delete arrive in the
//     order they were made, with the keys the store itself names them by.
//   - Every tenant writes the same keys with its own values, and a second
//     shared tenant does too: no watch delivers a change of another tenant.
//   - A watch from a revision delivers every change since it, and one resumed
//     after the last change received delivers those made while none was open.
//   - A seal of the tenant ends its watch with sdk.ErrTenantStoreSealed and
//     refuses a new one. A shared tenant is under the system barrier, so its
//     watch ends with the node's own seal.
//
// The nodes run in this process: the watch is served in process, and no
// transport carries it.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

const (
	storeWatchPassphrase = "tenant-store-watch-integration-secret"

	// storeWatchDeadline bounds one wait for changes a watch owes, or for
	// its end.
	storeWatchDeadline = 30 * time.Second
)

// storeWatchTenant is one tenant of the suite.
type storeWatchTenant struct {
	id        string
	isolation tenant.IsolationType
}

// storeWatchMode is one deployment: the node the changes are made on and the
// node the watches are open on.
type storeWatchMode struct {
	name    string
	tenants []storeWatchTenant
	start   func(t *testing.T) (writes, watches *qrdbnode.Node)
}

// storeWatchNeighbour is a second shared tenant: it shares the watched shared
// tenant's keyspace, and is written to but not watched.
var storeWatchNeighbour = storeWatchTenant{id: "neighbour", isolation: tenant.IsolationPrefix}

func TestTenantStoreWatch(t *testing.T) {
	shared := storeWatchTenant{id: "shared", isolation: tenant.IsolationPrefix}
	safe := storeWatchTenant{id: "safe", isolation: tenant.IsolationBarrier}
	ledger := storeWatchTenant{id: "ledger", isolation: tenant.IsolationRaft}
	for _, mode := range []storeWatchMode{
		{name: "standalone", tenants: []storeWatchTenant{shared, safe}, start: startStoreWatchStandalone},
		{name: "three members", tenants: []storeWatchTenant{shared, safe, ledger}, start: startStoreWatchCluster},
	} {
		t.Run(mode.name, func(t *testing.T) {
			writes, watches := mode.start(t)
			for _, tn := range append([]storeWatchTenant{storeWatchNeighbour}, mode.tenants...) {
				onboardStoreWatchTenant(t, writes, tn)
			}

			neighbour := resolveTenantStore(t, writes, storeWatchNeighbour.id)
			open := make(map[string]watch.Watcher)
			for _, tn := range mode.tenants {
				open[tn.id] = openStoreWatch(t, resolveTenantStore(t, watches, tn.id), "job/", 0)
			}

			// Every tenant writes the same keys before any watch is read, and
			// the neighbour before and after them.
			owed := make(map[string][]storeWatchChange)
			writeStoreEveryWay(t, neighbour, storeWatchNeighbour.id)
			for _, tn := range mode.tenants {
				owed[tn.id] = writeStoreEveryWay(t, resolveTenantStore(t, writes, tn.id), tn.id)
			}
			writeStoreEveryWay(t, neighbour, storeWatchNeighbour.id)
			// The last change of each tenant is made after every other
			// tenant's: a watch that delivered one of those would deliver it
			// before this.
			for _, tn := range mode.tenants {
				owed[tn.id] = append(owed[tn.id], putStoreKey(t, resolveTenantStore(t, writes, tn.id), "job/last", tn.id))
			}

			for _, tn := range mode.tenants {
				t.Run(tn.id, func(t *testing.T) {
					from := resolveTenantStore(t, watches, tn.id)
					want := owed[tn.id]
					revs := expectStoreChanges(t, open[tn.id], want)
					if !slices.IsSorted(revs) {
						t.Fatalf("the changes arrived with revisions %v, out of order", revs)
					}

					expectStoreChanges(t, openStoreWatch(t, from, "job/", revs[0]), want)

					// Changes made while no watch is open are not missed by
					// one resumed after the last change received.
					if err := open[tn.id].Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
					to := resolveTenantStore(t, writes, tn.id)
					missed := []storeWatchChange{putStoreKey(t, to, "job/away-1", tn.id), putStoreKey(t, to, "job/away-2", tn.id)}
					resumed := openStoreWatch(t, from, "job/", revs[len(revs)-1]+1)
					live := putStoreKey(t, to, "job/back", tn.id)
					expectStoreChanges(t, resumed, append(missed, live))

					sealed := openStoreWatch(t, from, "", 0)
					sealStoreWatchTenant(t, watches, tn)
					for name, w := range map[string]watch.Watcher{"resumed": resumed, "live": sealed} {
						if err := storeWatchEnd(t, w); !errors.Is(err, sdk.ErrTenantStoreSealed) {
							t.Errorf("the %s watch ended with %v; want sdk.ErrTenantStoreSealed", name, err)
						}
					}
					if _, err := from.WatchPrefix(context.Background(), "", 0); !errors.Is(err, sdk.ErrTenantStoreSealed) {
						t.Errorf("WatchPrefix on the sealed tenant's store = %v; want sdk.ErrTenantStoreSealed", err)
					}
				})
			}
		})
	}
}

// storeWatchChange is one change a watch delivered, or owes.
type storeWatchChange struct {
	kind       watch.EventType
	key, value string
}

// resolveTenantStore resolves tenantID's store on n as a layer above does. A
// member other than the one a tenant was created on serves it once the
// tenant's key and home have reached it.
// onboardStoreWatchTenant creates tn with its first admin, through n. A cluster
// that has just started refuses an isolated tenant, before anything is
// written, until every member has committed the features its home needs; only
// that refusal is retried. The create is asked rather than the node's
// capability report, which can name a feature active before it is.
func onboardStoreWatchTenant(t *testing.T, n *qrdbnode.Node, tn storeWatchTenant) {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR(tn.id + "-admin")
	if err != nil {
		t.Fatalf("NewCSR: %v", err)
	}
	pollUntil(fwdRetryBudget, 250*time.Millisecond, func() bool {
		_, err = n.Services().TenantOnboarding.OnboardTenant(context.Background(), &service.OnboardTenantRequest{
			ID:                tn.id,
			Name:              tn.id,
			IsolationType:     tn.isolation,
			BarrierAutoUnseal: true,
			AdminUsername:     "admin",
			AdminCSRPEM:       csrPEM,
		})
		var notActive *feature.NotActiveError
		return !errors.As(err, &notActive)
	})
	if err != nil {
		t.Fatalf("OnboardTenant(%s, %s): %v", tn.id, tn.isolation, err)
	}
}

func resolveTenantStore(t *testing.T, n *qrdbnode.Node, tenantID string) sdk.WatchableKVStore {
	t.Helper()
	var resolver sdk.TenantStoreResolver = n.Services().StoreResolver
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	var store kvstore.KVStore
	if err := retry(func() (err error) {
		if store, err = resolver.Resolve(ctx, tenantID); err != nil {
			return err
		}
		_, err = store.Exists(ctx, "job/none")
		return err
	}); err != nil {
		t.Fatalf("resolve %s's store: %v", tenantID, err)
	}
	watchable, ok := store.(sdk.WatchableKVStore)
	if !ok {
		t.Fatalf("%s's store %T cannot be watched", tenantID, store)
	}
	return watchable
}

func openStoreWatch(t *testing.T, store sdk.WatchableKVStore, prefix string, from int64) watch.Watcher {
	t.Helper()
	w, err := store.WatchPrefix(context.Background(), prefix, from)
	if err != nil {
		t.Fatalf("WatchPrefix(%q, %d): %v", prefix, from, err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func putStoreKey(t *testing.T, store sdk.WatchableKVStore, key, value string) storeWatchChange {
	t.Helper()
	if err := store.Put(context.Background(), key, []byte(value)); err != nil {
		t.Fatalf("Put(%s) of %s: %v", key, value, err)
	}
	return storeWatchChange{watch.EventPut, key, value}
}

// writeStoreEveryWay changes store by a put, a compare-and-swap, a guarded
// batch and a delete, all with values naming tenantID, and returns the changes
// a watch on "job/" owes for them.
func writeStoreEveryWay(t *testing.T, store sdk.WatchableKVStore, tenantID string) []storeWatchChange {
	t.Helper()
	ctx := context.Background()
	atomic, ok := store.(sdk.AtomicKVStore)
	if !ok {
		t.Fatalf("%s's store %T has no compare-and-swap", tenantID, store)
	}
	guarded, ok := store.(kvstore.GuardedBatchKVStore)
	if !ok {
		t.Fatalf("%s's store %T has no guarded batch", tenantID, store)
	}
	first, second, third := tenantID+"-1", tenantID+"-2", tenantID+"-3"

	owed := []storeWatchChange{putStoreKey(t, store, "job/1", first)}
	putStoreKey(t, store, "other/1", first)
	if swapped, err := atomic.CompareAndSwap(ctx, "job/1", []byte(first), []byte(second)); err != nil || !swapped {
		t.Fatalf("%s: CompareAndSwap = %v, %v; want applied", tenantID, swapped, err)
	}
	if applied, err := guarded.PutAllIfUnchanged(ctx, "job/1", []byte(second),
		[]kvstore.KV{{Key: "job/2", Value: []byte(third)}}); err != nil || !applied {
		t.Fatalf("%s: PutAllIfUnchanged = %v, %v; want applied", tenantID, applied, err)
	}
	if err := store.Delete(ctx, "job/1"); err != nil {
		t.Fatalf("%s: Delete: %v", tenantID, err)
	}
	return append(owed,
		storeWatchChange{watch.EventPut, "job/1", second},
		storeWatchChange{watch.EventPut, "job/2", third},
		storeWatchChange{watch.EventDelete, "job/1", ""})
}

// expectStoreChanges fails unless the next changes w delivers are want, in
// order, and returns the revision of each.
func expectStoreChanges(t *testing.T, w watch.Watcher, want []storeWatchChange) []int64 {
	t.Helper()
	deadline := time.After(storeWatchDeadline)
	var got []storeWatchChange
	var revs []int64
	for len(got) < len(want) {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				t.Fatalf("the watch ended with %v after %v; want %v", w.Err(), got, want)
			}
			for _, ev := range resp.Events {
				c := storeWatchChange{kind: ev.Type, key: string(ev.Kv.Key)}
				if ev.Type == watch.EventPut {
					c.value = string(ev.Kv.Value)
				}
				got = append(got, c)
				revs = append(revs, ev.Kv.ModRevision)
			}
		case <-deadline:
			t.Fatalf("the watch delivered %v; want %v", got, want)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("the watch delivered %v; want %v", got, want)
	}
	return revs
}

// storeWatchEnd waits for w to end and returns its reason. A change still
// arriving before the end fails the test: every change owed was received.
func storeWatchEnd(t *testing.T, w watch.Watcher) error {
	t.Helper()
	deadline := time.After(storeWatchDeadline)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				return w.Err()
			}
			if len(resp.Events) > 0 {
				t.Errorf("the watch delivered %d more changes before its end", len(resp.Events))
			}
		case <-deadline:
			t.Fatal("the watch did not end")
		}
	}
}

// sealStoreWatchTenant seals tn on n, and unseals the node again when that
// took the node's own seal, so the tenants after it are served.
func sealStoreWatchTenant(t *testing.T, n *qrdbnode.Node, tn storeWatchTenant) {
	t.Helper()
	if tn.isolation != tenant.IsolationPrefix {
		if err := n.BarrierRegistry().SealTenant(tn.id); err != nil {
			t.Fatalf("SealTenant(%s): %v", tn.id, err)
		}
		return
	}
	if err := n.BarrierRegistry().SystemBarrier().Seal(); err != nil {
		t.Fatalf("seal the node: %v", err)
	}
	t.Cleanup(func() { unsealStoreWatchNode(t, n) })
}

func unsealStoreWatchNode(t *testing.T, n *qrdbnode.Node) {
	t.Helper()
	ctx := context.Background()
	if err := n.Unseal(ctx, seal.MustCredentials(ctx, []byte(storeWatchPassphrase))); err != nil {
		t.Fatalf("unseal the node: %v", err)
	}
}

func startStoreWatchStandalone(t *testing.T) (writes, watches *qrdbnode.Node) {
	t.Helper()
	cfg := homeNodeConfig(t)
	cfg.Seal.Strategy = string(seal.StrategyPassphrase)
	n := openHomeNode(t, homeNodeMode{
		name:       "standalone",
		passphrase: storeWatchPassphrase,
		open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
			return qrdbnode.NewStandaloneNode(ctx, cfg, nil, homeNodeOptions()...)
		},
	}, cfg)
	createStoreWatchPool(t, n)
	return n, n
}

// startStoreWatchCluster starts three embedded members under a passphrase
// seal. The admin listener of each is on: a tenant's key reaches the other
// members through it.
func startStoreWatchCluster(t *testing.T) (writes, watches *qrdbnode.Node) {
	t.Helper()
	const size = 3
	ca := generateTestCA(t)
	raftPorts, quicPorts := allocatePorts(t, size), allocatePorts(t, size)
	adminPorts, grpcPorts := allocateTCPPorts(t, size), allocateTCPPorts(t, size)

	nodes := make([]*fwdNode, size)
	certs, keys := make([]string, size), make([]string, size)
	members := make(map[uint64]string, size)
	var peerAdmin []qrdbconfig.PeerAdminEntry
	for i := range size {
		raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		certs[i], keys[i] = ca.generateNodeCertWithSPIFFE(t, raftAddr, fwdTrustDomain)
		members[uint64(i+1)] = raftAddr
		peerAdmin = append(peerAdmin, qrdbconfig.PeerAdminEntry{
			RaftAddr: raftAddr, AdminURL: fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])})
		nodes[i] = &fwdNode{raftAddr: raftAddr, admin: adminPorts[i], grpc: grpcPorts[i], quic: quicPorts[i]}
	}

	var wg sync.WaitGroup
	errs := make([]error, size)
	for i, node := range nodes {
		cfg := fwdEmbeddedConfig(t, node, i, t.TempDir(), quicPorts[i], peerAdmin, embeddedPeerIdentities(t, i, certs))
		cfg.Seal.Strategy = string(seal.StrategyPassphrase)
		opts, serverOpts := fwdEmbeddedOptions(t, ca, certs[i], keys[i],
			func(*testCA) []qrdbnode.NodeOption { return homeNodeOptions() })
		wg.Go(func() {
			ctx := context.Background()
			if node.embedded, errs[i] = qrdbnode.NewClusteredNode(ctx, cfg, members, serverOpts, opts...); errs[i] != nil {
				return
			}
			errs[i] = node.embedded.Unseal(ctx, seal.MustCredentials(ctx, []byte(storeWatchPassphrase)))
		})
		t.Cleanup(func() {
			if node.embedded != nil {
				_ = node.embedded.Close()
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatalf("start the members: %v", err)
	}
	for _, port := range adminPorts {
		waitForAdmin(t, ca.Pool, port, 90*time.Second)
	}
	createStoreWatchPool(t, nodes[0].embedded)
	return nodes[0].embedded, nodes[1].embedded
}

// createStoreWatchPool catalogs the volume pool isolated tenants are placed on.
func createStoreWatchPool(t *testing.T, n *qrdbnode.Node) {
	t.Helper()
	pools, ok := n.BarrierRegistry().VolumeService()
	if !ok {
		t.Fatal("the node attached no volume catalog")
	}
	if err := retry(func() error {
		_, err := pools.CreatePool(context.Background(), volume.CreatePoolRequest{Name: "default"})
		return err
	}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
}
