//go:build integration

package integration_test

// TestTrustedDomainEntries_ThreeNodes proves the store of trusted-domain
// entries (internal/trusteddomain) over the replicated system store of three
// embedded nodes. No transport reaches the entries yet, so each node's store is
// opened on that node's own KV service.
//
//   - Three tenants set one name at once, each through another node: exactly one
//     wins, the others are refused as "held by another tenant", and every node
//     reads the winner. The same for its removal: only the holder removes it.
//   - A barrier-isolated tenant's barrier is sealed on every node. Its home
//     store, which every node read before, refuses; its entry still reads by
//     name, by longest match and by tenant on every node.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/trusteddomain"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

const (
	trustedDomainPassphrase = "trusted-domain-integration-secret"
	trustedDomainWindow     = 90 * time.Second
)

// startTrustedDomainNodes opens a three-node cluster of embedded nodes under a
// passphrase seal, which a tenant's own barrier needs, and unseals each.
func startTrustedDomainNodes(t *testing.T) []*qrdbnode.Node {
	t.Helper()
	const n = 3
	ca := generateTestCA(t)
	raftPorts, quicPorts := allocatePorts(t, n), allocatePorts(t, n)
	adminPorts, grpcPorts := allocateTCPPorts(t, n), allocateTCPPorts(t, n)
	members := make(map[uint64]string, n)
	var peerAdmin []qrdbconfig.PeerAdminEntry
	certs, keys := make([]string, n), make([]string, n)
	for i := range n {
		addr := fmt.Sprintf("127.0.0.1:%d", raftPorts[i])
		members[uint64(i+1)] = addr
		peerAdmin = append(peerAdmin, qrdbconfig.PeerAdminEntry{RaftAddr: addr, AdminURL: fmt.Sprintf("https://127.0.0.1:%d", adminPorts[i])})
		certs[i], keys[i] = ca.generateNodeCertWithSPIFFE(t, addr, fwdTrustDomain)
	}

	nodes, errs := make([]*qrdbnode.Node, n), make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		member := &fwdNode{raftAddr: members[uint64(i+1)], admin: adminPorts[i], grpc: grpcPorts[i], quic: quicPorts[i]}
		cfg := fwdEmbeddedConfig(t, member, i, t.TempDir(), quicPorts[i], peerAdmin, embeddedPeerIdentities(t, i, certs))
		cfg.Seal.Strategy = string(seal.StrategyPassphrase)
		opts, serverOpts := fwdEmbeddedOptions(t, ca, certs[i], keys[i], func(*testCA) []qrdbnode.NodeOption { return homeNodeOptions() })
		wg.Go(func() {
			node, err := qrdbnode.NewClusteredNode(context.Background(), cfg, members, serverOpts, opts...)
			if err != nil {
				errs[i] = err
				return
			}
			nodes[i] = node
			if node.IsSealed() {
				errs[i] = node.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte(trustedDomainPassphrase)))
			}
		})
	}
	wg.Wait()
	t.Cleanup(func() {
		for _, node := range nodes {
			if node != nil {
				_ = node.Close()
			}
		}
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("start node %d: %v", i+1, err)
		}
	}
	// A clustered node hands out its services once the restart release check
	// has admitted it.
	for i, node := range nodes {
		if !pollUntil(trustedDomainWindow, 100*time.Millisecond, func() bool { return node.Services() != nil }) {
			t.Fatalf("node %d was not admitted: %v", i+1, node.Refusal())
		}
	}
	// A barrier tenant's create is refused until every member has advertised
	// per-node-barrier-keys and the feature is active, and until
	// cluster-shard-ids is active: its home group claims a shard ID.
	for i, node := range nodes {
		var active []string
		if !pollUntil(trustedDomainWindow, 100*time.Millisecond, func() bool {
			caps, err := node.Services().Admin.Capabilities(context.Background())
			if err != nil {
				t.Fatalf("node %d: Capabilities: %v", i+1, err)
			}
			active = caps.ActiveFeatures
			return slices.Contains(active, string(featuregate.GuardedWrites)) &&
				slices.Contains(active, string(featuregate.PerNodeBarrierKeys)) &&
				slices.Contains(active, string(featuregate.ClusterShardIDs))
		}) {
			t.Fatalf("node %d did not activate guarded writes, per-node barrier keys and cluster shard IDs: active %v", i+1, active)
		}
	}
	return nodes
}

// retryStore calls f until it answers something else than a failed store call,
// which a group that is electing its leader gives.
func retryStore(f func() error) error {
	var err error
	pollUntil(trustedDomainWindow, 250*time.Millisecond, func() bool {
		err = f()
		var failed *trusteddomain.StoreError
		return !errors.As(err, &failed)
	})
	return err
}

func TestTrustedDomainEntries_ThreeNodes(t *testing.T) {
	ctx := context.Background()
	nodes := startTrustedDomainNodes(t)
	stores := make([]*trusteddomain.Store, len(nodes))
	for i, n := range nodes {
		kv, ok := lifecycle.NewKVStoreAdapter(n.Services().KV).(kvstore.AtomicKVStore)
		if !ok {
			t.Fatalf("node %d's system store has no guarded writes", i+1)
		}
		stores[i] = trusteddomain.New(kv)
	}
	// requireEntry fails unless every node reads want by its name, by the
	// longest match of a name under it, and in its tenant's list.
	requireEntry := func(when string, want trusteddomain.Entry) {
		t.Helper()
		for i, s := range stores {
			for how, read := range map[string]func() (trusteddomain.Entry, error){
				"Get":   func() (trusteddomain.Entry, error) { return s.Get(ctx, want.Name) },
				"Match": func() (trusteddomain.Entry, error) { return s.Match(ctx, "www."+want.Name) },
				"List": func() (trusteddomain.Entry, error) {
					entries, err := s.List(ctx, want.TenantID)
					if i := slices.Index(entries, want); i >= 0 {
						return entries[i], err
					}
					return trusteddomain.Entry{}, err
				},
			} {
				var got trusteddomain.Entry
				err := retryStore(func() (err error) { got, err = read(); return err })
				if err != nil || got != want {
					t.Errorf("%s: node %d %s = %v, %v; want %v", when, i+1, how, got, err, want)
				}
			}
		}
	}

	t.Run("of tenants that set one name at once one wins", func(t *testing.T) {
		for round := range 20 {
			name := fmt.Sprintf("race-%d.example", round)
			errs := make([]error, len(stores))
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i, s := range stores {
				wg.Go(func() {
					<-start
					errs[i] = retryStore(func() error {
						_, err := s.Set(ctx, fmt.Sprintf("racer-%d", i+1), name)
						return err
					})
				})
			}
			close(start)
			wg.Wait()
			winner := -1
			for i, err := range errs {
				switch {
				case err == nil && winner < 0:
					winner = i
				case err == nil:
					t.Fatalf("%s: nodes %d and %d both set it", name, winner+1, i+1)
				case !errors.Is(err, trusteddomain.ErrHeldByAnotherTenant):
					t.Fatalf("%s: the refusal on node %d is %v", name, i+1, err)
				}
			}
			if winner < 0 {
				t.Fatalf("%s: nobody set it: %v", name, errs)
			}
			held := trusteddomain.Entry{Name: name, TenantID: fmt.Sprintf("racer-%d", winner+1)}
			requireEntry("after the race", held)

			loser := (winner + 1) % len(stores)
			if err := retryStore(func() error { return stores[loser].Remove(ctx, fmt.Sprintf("racer-%d", loser+1), name) }); !errors.Is(err, trusteddomain.ErrHeldByAnotherTenant) {
				t.Fatalf("%s: removal by another tenant = %v, want ErrHeldByAnotherTenant", name, err)
			}
			requireEntry("after another tenant's removal", held)
		}
	})

	t.Run("every node reads a sealed tenant's entry", func(t *testing.T) {
		const tenantID = "sealed-corp"
		pools, ok := nodes[0].BarrierRegistry().VolumeService()
		if !ok {
			t.Fatal("the node attached no volume catalog")
		}
		if err := retry(func() error {
			_, err := pools.CreatePool(ctx, volume.CreatePoolRequest{Name: "default"})
			return err
		}); err != nil {
			t.Fatalf("CreatePool: %v", err)
		}
		onboardHomeTenant(t, nodes[0], tenantID, tenant.IsolationBarrier)
		want := trusteddomain.Entry{Name: "corp.example", TenantID: tenantID}
		if err := retryStore(func() error { _, err := stores[0].Set(ctx, tenantID, "Corp.Example."); return err }); err != nil {
			t.Fatalf("Set: %v", err)
		}

		// readHome reads a key in the tenant's home, behind its barrier.
		readHome := func(n *qrdbnode.Node) error {
			tctx, cancel := context.WithTimeout(tenant.WithTenantID(ctx, tenantID), 10*time.Second)
			defer cancel()
			home, err := n.Services().StoreResolver.Resolve(tctx, tenantID)
			if err != nil {
				return err
			}
			_, err = home.Get(tctx, "__sys:users/probe")
			return err
		}
		for i, n := range nodes {
			if err := retry(func() error { return readHome(n) }); err != nil {
				t.Fatalf("node %d cannot read the open tenant's home: %v", i+1, err)
			}
		}
		requireEntry("with the barrier open", want)

		for i, n := range nodes {
			if err := n.BarrierRegistry().SealTenant(tenantID); err != nil {
				t.Fatalf("node %d: SealTenant: %v", i+1, err)
			}
		}
		requireSealed := func(when string) {
			t.Helper()
			for i, n := range nodes {
				status, err := n.BarrierRegistry().TenantStatus(tenantID)
				if err != nil || !status.Sealed {
					t.Fatalf("%s: node %d: barrier status %+v, %v; want sealed", when, i+1, status, err)
				}
				if err := readHome(n); err == nil {
					t.Fatalf("%s: node %d still reads the sealed tenant's home", when, i+1)
				}
			}
		}
		requireSealed("before the reads")
		requireEntry("with the barrier sealed", want)
		requireSealed("after the reads")
	})
}
