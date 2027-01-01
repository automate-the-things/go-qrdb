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

package lifecycle_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// upgradeTenant is the tenant upgradeCluster places databases for.
const upgradeTenant = "acme"

// upgradeCluster is two nodes of a rolling upgrade: node-1, which creates
// tenant databases, and node-2, whose key receiver speaks key-delivery wire
// version 1 only until upgraded is set. Both hold the tenant's barrier, node-2
// as the uninitialized shell placement registers.
type upgradeCluster struct {
	svc       service.DatabaseServicer
	store     *placement.Store
	follower  *seal.BarrierRegistry
	shards    *recordedShards
	reconcile func(context.Context)
	upgraded  atomic.Bool
	// admin is the admin URL each node is reached at, and followerURL the one
	// node-2 serves its key receiver on.
	admin       adminURLs
	followerURL string
}

func newUpgradeCluster(t *testing.T) *upgradeCluster {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	c := &upgradeCluster{shards: &recordedShards{}}

	kv := kvstore.NewMemoryKVStore()
	store, err := placement.NewStore(kv)
	if err != nil {
		t.Fatal(err)
	}
	c.store = store

	// Both nodes wrap the tenant's root key with the one system barrier key.
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatal(err)
	}
	if err := system.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	register := func() (*seal.BarrierRegistry, *seal.TenantBarrier) {
		reg, _, allocator := sealtest.PooledRegistry(t, system)
		sealtest.ReserveVolumeTenant(t, allocator, upgradeTenant)
		_, tb, err := reg.RegisterVolumeTenant(ctx, upgradeTenant, true)
		if err != nil {
			t.Fatalf("RegisterVolumeTenant: %v", err)
		}
		return reg, tb
	}
	leader, leaderTenant := register()
	if err := leaderTenant.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("initialize the tenant: %v", err)
	}
	c.follower, _ = register()

	pki := t.TempDir()
	ca, err := qrdbdharness.NewCA(pki)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca.CertPEM)
	issue := func(node string) (tls.Certificate, []byte) {
		kp, err := ca.Issue(filepath.Join(pki, node), qrdbdharness.WithSubject(node, "raft"), qrdbdharness.WithServerAuth(),
			qrdbdharness.WithSPIFFEID(qrdbconfig.DefaultClusterTrustDomain, "/node/"+node))
		if err != nil {
			t.Fatal(err)
		}
		pair, err := tls.X509KeyPair(kp.CertPEM, kp.KeyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return pair, kp.CertPEM
	}
	leaderCert, _ := issue("node-1")
	followerCert, followerPEM := issue("node-2")

	srv := c.serveFollower(t, pool, followerCert, followerPEM)
	transport := srv.Client().Transport.(*http.Transport).Clone()
	transport.ForceAttemptHTTP2 = false
	transport.TLSClientConfig.NextProtos = keydelivery.Protocols
	transport.TLSClientConfig.Certificates = []tls.Certificate{leaderCert}
	c.followerURL = srv.URL
	c.admin = adminURLs{"node-2:9000": srv.URL}
	sender, err := clusterkeys.NewSender(c.admin, &http.Client{Transport: transport},
		pool, qrdbconfig.DefaultClusterTrustDomain, nil, nil, logger)
	if err != nil {
		t.Fatal(err)
	}

	scheduler, err := placement.NewScheduler(twoNodes{})
	if err != nil {
		t.Fatal(err)
	}
	claimer, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatal(err)
	}
	mgr := databasetest.NewManager(logger, t.TempDir())
	mgr.SetShardIDClaimer(claimer)
	t.Cleanup(func() { _ = mgr.Close() })
	c.svc = service.NewDatabaseService(mgr,
		service.WithTenantInfoLookup(raftTenants{}),
		service.WithPlacementStore(store),
		service.WithPlacementScheduler(scheduler),
		service.WithDatabaseLogger(logger),
		service.WithKeyDistributor(sender),
		service.WithBarrierLookup(leader),
		service.WithLocalNodeID("node-1"),
	)
	c.reconcile = server.NewTenantShardReconciler(store, c.shards, "node-2", logger,
		server.WithBarrierReadiness(c.follower)).ReconcileOnce
	return c
}

// serveFollower serves node-2's key receiver over TLS, offering the wire
// versions of the release the node runs at the time of the handshake.
func (c *upgradeCluster) serveFollower(t *testing.T, pool *x509.CertPool, cert tls.Certificate, certPEM []byte) *httptest.Server {
	t.Helper()
	dec, err := keydelivery.PrivateKeyFor(keydelivery.KEMP256, cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	kd, err := keydelivery.NewReceiver([]keydelivery.Decrypter{dec}, "node-2")
	if err != nil {
		t.Fatal(err)
	}
	recv, err := clusterkeys.NewReceiver(kd, c.follower, c.store, qrdbconfig.DefaultClusterTrustDomain, "node-2",
		pool, nil, nil, certPEM, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
	mux.HandleFunc("/v1/cluster/keydelivery", recv.Handler())
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.VerifyClientCertIfGiven,
		ClientCAs:  pool,
		NextProtos: append([]string{"h2", "http/1.1"}, keydelivery.Protocols...),
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			if c.upgraded.Load() {
				return nil, nil
			}
			earlier := srv.TLS.Clone()
			earlier.NextProtos = []string{"h2", "http/1.1", "qrdb-keydelivery/1"}
			return earlier, nil
		},
	}
	keydelivery.ServeProtocols(srv.Config)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// A database created while the chosen replica's node shares no key-delivery
// wire version with this one is refused with an error naming that node, and
// nothing of it is stored. Created again once the node is upgraded, it is
// placed, the replica's node holds the tenant's key, and its reconciler starts
// the replica as soon as the tenant is unsealed there.
func TestPlacement_KeyDeliveryAcrossAnUpgrade(t *testing.T) {
	c := newUpgradeCluster(t)
	ctx := tenant.WithTenantID(context.Background(), upgradeTenant)
	cfg := database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory, Replicas: 2}

	_, err := c.svc.CreateForTenant(ctx, cfg)
	var refusal *clusterkeys.WireVersionError
	if !errors.As(err, &refusal) {
		t.Fatalf("CreateForTenant during the upgrade = %v, want *clusterkeys.WireVersionError", err)
	}
	if refusal.PeerNode != "node-2" {
		t.Fatalf("WireVersionError.PeerNode = %q, want node-2", refusal.PeerNode)
	}
	if _, err := c.store.Get(ctx, upgradeTenant, "orders"); !errors.Is(err, placement.ErrPlacementNotFound) {
		t.Fatalf("placement after the refusal: %v, want ErrPlacementNotFound", err)
	}
	if _, err := c.svc.GetForTenant(ctx, "orders"); err == nil {
		t.Fatal("the refused database is in the catalog")
	}

	c.upgraded.Store(true)
	if _, err := c.svc.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant after the upgrade: %v", err)
	}
	c.reconcile(ctx)
	if got := c.shards.attached; len(got) != 0 {
		t.Fatalf("attached %v while the tenant is sealed on node-2", got)
	}
	if err := c.follower.UnsealTenant(ctx, upgradeTenant, seal.Credentials{}); err != nil {
		t.Fatalf("unseal the tenant on node-2 with the delivered key: %v", err)
	}
	c.reconcile(ctx)
	if got := c.shards.attached; len(got) != 1 || got[0] != (server.StartedShard{TenantID: upgradeTenant, Database: "orders"}) {
		t.Fatalf("attached %v, want node-2's replica of acme/orders", got)
	}
}

// A database or home group whose chosen replica's node does not answer when it
// is asked for its node key is refused, and nothing of it is stored. The node
// comes back running the earlier release, which is refused by name; once it is
// upgraded the same call places the group and the node holds the tenant's key.
func TestPlacement_KeyDeliveryNodeDoesNotAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		db    string
		place func(context.Context, service.DatabaseServicer) error
	}{
		"database": {"orders", func(ctx context.Context, svc service.DatabaseServicer) error {
			_, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory, Replicas: 2})
			return err
		}},
		"tenant home": {database.TenantHomeName, func(ctx context.Context, svc service.DatabaseServicer) error {
			_, err := svc.(*service.DatabaseService).ProvisionTenantHome(ctx, upgradeTenant)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c := newUpgradeCluster(t)
			ctx := tenant.WithTenantID(context.Background(), upgradeTenant)
			notStored := func(when string) {
				t.Helper()
				if _, err := c.store.Get(ctx, upgradeTenant, tc.db); !errors.Is(err, placement.ErrPlacementNotFound) {
					t.Fatalf("placement after %s: %v, want ErrPlacementNotFound", when, err)
				}
			}
			stopped := httptest.NewServer(http.NotFoundHandler())
			stopped.Close()

			c.admin["node-2:9000"] = stopped.URL
			if err := tc.place(ctx, c.svc); !errors.Is(err, clusterkeys.ErrNodeKeyFetch) {
				t.Fatalf("place while node-2 is unreachable = %v, want ErrNodeKeyFetch", err)
			}
			notStored("the unreachable node's refusal")

			c.admin["node-2:9000"] = c.followerURL
			var refusal *clusterkeys.WireVersionError
			if err := tc.place(ctx, c.svc); !errors.As(err, &refusal) {
				t.Fatalf("place on the earlier release = %v, want *clusterkeys.WireVersionError", err)
			}
			notStored("the earlier release's refusal")

			c.upgraded.Store(true)
			if err := tc.place(ctx, c.svc); err != nil {
				t.Fatalf("place once node-2 answers: %v", err)
			}
			if _, err := c.store.Get(ctx, upgradeTenant, tc.db); err != nil {
				t.Fatalf("placement once node-2 answers: %v", err)
			}
			if err := c.follower.UnsealTenant(ctx, upgradeTenant, seal.Credentials{}); err != nil {
				t.Fatalf("unseal the tenant on node-2 with the delivered key: %v", err)
			}
		})
	}
}

// recordedShards is a server.ShardLifecycle that records what it starts.
type recordedShards struct{ attached []server.StartedShard }

func (r *recordedShards) Attach(_ context.Context, tenantID, db string) error {
	r.attached = append(r.attached, server.StartedShard{TenantID: tenantID, Database: db})
	return nil
}
func (r *recordedShards) Close(string, string) error            { return nil }
func (r *recordedShards) CloseAndPurge(string, string) error    { return nil }
func (r *recordedShards) ListStarted() []server.StartedShard    { return r.attached }
func (r *recordedShards) StartedAsObserver(string, string) bool { return false }

// adminURLs resolves each Raft address in it to its admin URL.
type adminURLs map[string]string

func (a adminURLs) ResolveAdminURL(raftAddr string) string { return a[raftAddr] }

// twoNodes is the topology of node-1 and node-2.
type twoNodes struct{}

func (twoNodes) Nodes() []placement.NodeLoad {
	return []placement.NodeLoad{
		{NodeID: "node-1", RaftAddr: "node-1:9000", Healthy: true},
		{NodeID: "node-2", RaftAddr: "node-2:9000", Healthy: true},
	}
}

// raftTenants looks up every tenant as one with dedicated Raft groups.
type raftTenants struct{}

func (raftTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationRaft}, nil
}
