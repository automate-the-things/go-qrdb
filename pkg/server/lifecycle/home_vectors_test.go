//go:build qrdb_vector

// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	vecTenant = "acme"   // an isolated tenant
	vecShared = "shared" // a tenant of the shared type
	vecMarker = "qrdb1729vectormarker"
)

// vectorTenants reports every tenant isolated but vecShared.
type vectorTenants struct{ tenant.TenantServicer }

func (vectorTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	info := &tenant.TenantInfo{ID: id, Name: id, IsolationType: tenant.IsolationBarrier}
	if id == vecShared {
		info.IsolationType = tenant.IsolationPrefix
	}
	return info, nil
}

// placementMap is a placement table in memory.
type placementMap struct {
	mu   sync.Mutex
	recs map[string][]byte
}

func (p *placementMap) Put(_ context.Context, key string, value []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recs[key] = value
	return nil
}

func (p *placementMap) Get(_ context.Context, key string) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.recs[key], nil
}

func (p *placementMap) Delete(_ context.Context, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.recs, key)
	return nil
}

func (p *placementMap) Scan(_ context.Context, prefix string, fn func(string, []byte) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for key, value := range p.recs {
		if strings.HasPrefix(key, prefix) {
			if err := fn(key, value); err != nil {
				return err
			}
		}
	}
	return nil
}

// vectorNode is a node with the isolated tenant vecTenant, its home and the
// node-wide vector store.
type vectorNode struct {
	*homeFixture
	srv      *server.Server
	mgr      *database.Manager
	nodeWide vectorstorage.Storage
	homeDir  string // holds the home's vector store
}

// newVectorNode returns a standalone node, or a one-node cluster whose tenant
// home is a Raft group.
func newVectorNode(t *testing.T, raft bool) *vectorNode {
	t.Helper()
	n := &vectorNode{homeFixture: encryptedHomeFixture(t)}
	n.addTenant(t, vecTenant)

	log := logger.NewAdapter(newMinimalLogger(slog.New(slog.DiscardHandler)))
	stg, err := vectorstorage.NewPebbleVectorStorage(vectorstorage.DefaultConfig(filepath.Join(n.dataDir, "vector")), log)
	if err != nil {
		t.Fatalf("NewPebbleVectorStorage: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	n.nodeWide = stg
	nodeWide, err := service.NewVectorService(stg, log)
	if err != nil {
		t.Fatalf("NewVectorService: %v", err)
	}

	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	system := &server.DatabaseServices{
		Name:   tenant.DefaultDatabase,
		KV:     service.NewKVService(host, 0),
		MVCC:   service.NewMVCCKVService(host, 0),
		Index:  service.NewIndexService(host, 0),
		Vector: nodeWide,
	}

	var opts []server.ServerOption
	if raft {
		f := n.raftHome(t)
		opts = append(opts, server.WithRaftBackendFactory(f))
	} else {
		node := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendPebble, homeDataDir: n.dataDir}
		if !AttachLocalTenantHomes(node, n.reg, &closableGate{}) {
			t.Fatal("AttachLocalTenantHomes refused")
		}
		t.Cleanup(func() { _ = node.localHomes.Close() })
		n.homeDir = filepath.Join(node.localHomes.HomeDir(vecTenant), homeVectorDir)
	}

	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: system.KV, Index: system.Index, Vector: nodeWide})
	n.mgr = databasetest.NewManager(nil, t.TempDir())
	n.mgr.SetKeyspaceReclaimer(reclaim)
	dbReg := server.NewDatabaseServiceRegistry(tenant.DefaultDatabase)
	dbReg.Register(tenant.DefaultDatabase, system)
	n.srv = server.New(&config.Config{}, system.KV, nil, append(opts,
		server.WithBarrierRegistry(n.reg),
		server.WithTenantService(vectorTenants{}),
		server.WithDatabaseManager(n.mgr),
		server.WithKeyspaceReclaimService(reclaim),
		server.WithDatabaseServiceRegistry(dbReg))...)
	for _, id := range []string{vecTenant, vecShared} {
		if _, err := n.mgr.Create(database.DatabaseConfig{TenantID: id, Name: "orders", Backend: database.BackendMemory}); err != nil {
			t.Fatalf("Create(%s/orders): %v", id, err)
		}
	}
	return n
}

// raftHome starts vecTenant's home as a Raft group of one replica.
func (n *vectorNode) raftHome(t *testing.T) *server.RaftBackendFactory {
	t.Helper()
	ctx := context.Background()
	const addr, node, shardID = "127.0.0.1:63001", "node-1", 2410
	dir := t.TempDir()
	host, err := quicraft.NewHost(quicraftconfig.HostConfig{
		WALDir: filepath.Join(dir, "wal"), NodeHostDir: filepath.Join(dir, "nodehost"),
		RaftAddress: addr, ListenAddress: addr, DeploymentID: 1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	store, err := placement.NewStore(&placementMap{recs: make(map[string][]byte)})
	if err != nil {
		t.Fatalf("placement.NewStore: %v", err)
	}
	if err := store.Put(ctx, &placement.Placement{
		TenantID: vecTenant, Database: database.TenantHomeName, ShardID: shardID, RF: 1, LeaderReplicaID: 1,
		Replicas: []placement.Replica{{ReplicaID: 1, NodeID: node, RaftAddr: addr}},
	}); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	f := server.NewRaftBackendFactoryFromManager(host, 1, addr, n.reg, databasetest.NewManager(nil, t.TempDir()),
		slog.New(slog.DiscardHandler), server.WithPlacementInfoSource(store, node, n.reg.LocalTenantDataRoot))
	t.Cleanup(func() { _ = f.CloseAll() })
	if _, err := f.Services(ctx, vecTenant, database.TenantHomeName); err != nil {
		t.Fatalf("home group: %v", err)
	}
	root, err := n.reg.LocalTenantDataRoot(ctx, vecTenant)
	if err != nil {
		t.Fatalf("LocalTenantDataRoot: %v", err)
	}
	n.homeDir = filepath.Join(root, "databases", database.TenantHomeName, "vector-2410")
	return f
}

// vectors returns the vector service of tenantID's database db, resolved as a
// transport resolves it.
func (n *vectorNode) vectors(t *testing.T, tenantID, db string) service.VectorServicer {
	t.Helper()
	svc, err := n.srv.ServiceRegistry().VectorService(tenantID, db)
	if err != nil {
		t.Fatalf("VectorService(%s/%s): %v", tenantID, db, err)
	}
	return svc
}

// fill creates the namespace docs in tenantID's database db and stores one
// vector, the marker in its metadata.
func (n *vectorNode) fill(t *testing.T, tenantID, db string) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	svc := n.vectors(t, tenantID, db)
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace(%s/%s): %v", tenantID, db, err)
	}
	if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
		Namespace: "docs", ID: 7, Vector: []float32{1, 2}, Metadata: map[string]any{"note": vecMarker},
	}); err != nil {
		t.Fatalf("UpsertVector(%s/%s): %v", tenantID, db, err)
	}
}

// read reads the vector fill stored.
func (n *vectorNode) read(t *testing.T, tenantID, db string) error {
	t.Helper()
	got, err := n.vectors(t, tenantID, db).GetVector(tenant.WithTenantID(context.Background(), tenantID), &service.GetVectorRequest{
		Namespace: "docs", ID: 7, IncludeVector: true, IncludeMetadata: true,
	})
	if err == nil && (len(got.Vector) != 2 || got.Metadata["note"] != vecMarker) {
		t.Errorf("GetVector(%s/%s) = %+v; want the stored vector", tenantID, db, got)
	}
	return err
}

// nodeWideNamespaces returns the names of the node-wide store's namespaces.
func (n *vectorNode) nodeWideNamespaces(t *testing.T) []string {
	t.Helper()
	infos, err := n.nodeWide.ListNamespaces(context.Background())
	if err != nil {
		t.Fatalf("ListNamespaces: %v", err)
	}
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name)
	}
	return names
}

// onBothVectorNodes runs fn on a standalone and on a Raft node.
func onBothVectorNodes(t *testing.T, fn func(t *testing.T, n *vectorNode)) {
	t.Helper()
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) { fn(t, newVectorNode(t, raft)) })
	}
}

// TestVectors_LiveInTenantHome_StandaloneAndRaft: the vectors of an isolated
// tenant are written to its home, encrypted under its barrier. A sealed
// tenant's vectors are refused, and are served again once it is unsealed. A
// drop takes the dropped database's vectors from the home and no other's.
func TestVectors_LiveInTenantHome_StandaloneAndRaft(t *testing.T) {
	onBothVectorNodes(t, func(t *testing.T, n *vectorNode) {
		ctx := tenant.WithTenantID(context.Background(), vecTenant)
		n.fill(t, vecTenant, "orders")
		n.fill(t, vecTenant, tenant.DefaultDatabase)
		if err := n.read(t, vecTenant, "orders"); err != nil {
			t.Fatalf("GetVector: %v", err)
		}
		if _, err := os.Stat(n.homeDir); err != nil {
			t.Fatalf("no vector store in the home: %v", err)
		}
		if names := n.nodeWideNamespaces(t); len(names) != 0 {
			t.Errorf("the node-wide store holds %q", names)
		}

		tb := n.barrier(t, vecTenant)
		held := n.vectors(t, vecTenant, "orders")
		if err := tb.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
		if hits := filesContaining(t, []byte(vecMarker), n.poolRoot, n.dataDir); len(hits) != 0 {
			t.Errorf("the vectors are readable on disk: %v", hits)
		}
		if _, err := held.GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 7}); !refusedHome(err) {
			t.Errorf("GetVector of a sealed tenant = %v; want a typed refusal", err)
		}
		if _, err := held.CreateNamespace(ctx, &service.CreateNamespaceRequest{
			Namespace: "late", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
		}); !refusedHome(err) {
			t.Errorf("CreateNamespace of a sealed tenant = %v; want a typed refusal", err)
		}
		if names := n.nodeWideNamespaces(t); len(names) != 0 {
			t.Errorf("a sealed tenant's write fell back to the node-wide store: %q", names)
		}

		if err := tb.Unseal(ctx, seal.Credentials{}); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
		var err error
		for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if err = n.read(t, vecTenant, "orders"); err == nil {
				break
			}
		}
		if err != nil {
			t.Fatalf("GetVector after the unseal: %v", err)
		}

		if err := n.mgr.DropForTenant(ctx, "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		if _, err := n.mgr.Create(database.DatabaseConfig{TenantID: vecTenant, Name: "orders", Backend: database.BackendMemory}); err != nil {
			t.Fatalf("Create again: %v", err)
		}
		list, err := n.vectors(t, vecTenant, "orders").ListNamespaces(ctx, &service.ListNamespacesRequest{Limit: 10})
		if err != nil || len(list.Namespaces) != 0 {
			t.Errorf("namespaces after the drop = %+v, %v; want none", list, err)
		}
		if err := n.read(t, vecTenant, tenant.DefaultDatabase); err != nil {
			t.Errorf("the default database's vector after the drop: %v; want it kept", err)
		}
	})
}

// refusedHome reports whether err is the typed refusal of a sealed or closed
// home.
func refusedHome(err error) bool {
	return errors.Is(err, seal.ErrSealed) || errors.Is(err, homecoord.ErrHomeUnavailable)
}

// TestDataDir_HoldsNoSharedVectorStore: the node's data directory holds no
// vector of an isolated tenant. The store there keeps those of a tenant of
// the shared type, which has no home.
func TestDataDir_HoldsNoSharedVectorStore(t *testing.T) {
	onBothVectorNodes(t, func(t *testing.T, n *vectorNode) {
		n.fill(t, vecTenant, "orders")
		n.fill(t, vecTenant, tenant.DefaultDatabase)
		n.fill(t, vecShared, "orders")
		names := n.nodeWideNamespaces(t)
		if len(names) != 1 || !strings.Contains(names[0], vecShared) {
			t.Errorf("the node's data directory holds the vector namespaces %q; want only those of %q", names, vecShared)
		}
	})
}

// TestLocalHome_CloseEndsVectorJobsBeforeTheStore: a home that closes ends
// an index rebuild still running, closes its store with no error, and serves
// the vectors at the next open.
func TestLocalHome_CloseEndsVectorJobsBeforeTheStore(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, vecTenant)
	h := openHome(t, f.homes, tb)
	svc, err := h.vectors.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	for id := uint64(1); id <= 200; id++ {
		if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "docs", ID: id, Vector: []float32{float32(id), 1}}); err != nil {
			t.Fatalf("UpsertVector: %v", err)
		}
	}
	if _, err := svc.RebuildIndex(ctx, &service.RebuildIndexRequest{Namespace: "docs", Async: true}); err != nil {
		t.Fatalf("RebuildIndex: %v", err)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := h.vectors.Open(); !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Errorf("Open after the close = %v; want homecoord.ErrHomeUnavailable", err)
	}
	again, err := openHome(t, f.newHomes(t), tb).vectors.Open()
	if err != nil {
		t.Fatalf("Open again: %v", err)
	}
	if _, err := again.GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 200}); err != nil {
		t.Errorf("GetVector after the reopen: %v", err)
	}
}

// TestLocalHome_MemoryVectorsOutliveAClose: a memory home's vectors survive
// the close of the home, as its records do, and go with the tenant.
func TestLocalHome_MemoryVectorsOutliveAClose(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, vecTenant)
	homes := f.newHomesOn(t, database.BackendMemory)
	svc, err := openHome(t, homes, tb).vectors.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := tb.Unseal(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	svc, err = openHome(t, homes, tb).vectors.Open()
	if err != nil {
		t.Fatalf("Open after the unseal: %v", err)
	}
	if _, err := svc.GetNamespaceInfo(ctx, &service.GetNamespaceInfoRequest{Namespace: "docs"}); err != nil {
		t.Errorf("the namespace after the unseal: %v; want it kept", err)
	}
}

// TestLocalHome_EnableEncryptionReencryptsVectors: enabling encryption on a
// tenant re-encrypts its home's vectors with its records.
func TestLocalHome_EnableEncryptionReencryptsVectors(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	tb := f.addTenant(t, "vt")
	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(f.homes)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	svc, err := openHome(t, f.homes, tb).vectors.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
		Namespace: "docs", ID: 7, Vector: []float32{1, 2}, Metadata: map[string]any{"note": vecMarker},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}

	if err := hostReg.MigrateEncryption(ctx, "vt", seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("home-vectors-migrate")),
	}); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}
	svc, err = openHome(t, f.homes, f.barrier(t, "vt")).vectors.Open()
	if err != nil {
		t.Fatalf("Open after the migration: %v", err)
	}
	got, err := svc.GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 7, IncludeMetadata: true})
	if err != nil || got.Metadata["note"] != vecMarker {
		t.Errorf("GetVector after the migration = %+v, %v; want the stored vector", got, err)
	}
	if err := f.homes.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if hits := filesContaining(t, []byte(vecMarker), f.homes.HomeDir("vt")); len(hits) != 0 {
		t.Errorf("the vectors are readable on disk after the migration: %v", hits)
	}
}

// TestRaftHome_EnableEncryptionReencryptsVectors is
// TestLocalHome_EnableEncryptionReencryptsVectors on a home group's shard.
func TestRaftHome_EnableEncryptionReencryptsVectors(t *testing.T) {
	ctx := context.Background()
	n := &vectorNode{homeFixture: newHomeFixture(t, seal.NewNoneStrategy())}
	n.addTenant(t, vecTenant)
	f := n.raftHome(t)
	home := func() service.VectorServicer {
		t.Helper()
		svcs, err := f.Services(ctx, vecTenant, database.TenantHomeName)
		if err != nil {
			t.Fatalf("Services: %v", err)
		}
		return svcs.Vector
	}
	svc := home()
	if _, err := svc.CreateNamespace(ctx, &service.CreateNamespaceRequest{
		Namespace: "docs", Dimension: 2, DistanceMetric: "L2", IndexType: "HNSW",
	}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := svc.UpsertVector(ctx, &service.UpsertVectorRequest{
		Namespace: "docs", ID: 7, Vector: []float32{1, 2}, Metadata: map[string]any{"note": vecMarker},
	}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
	if err := f.MigrateTenantEncryption(ctx, vecTenant, seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("home-vectors-migrate")),
	}); err != nil {
		t.Fatalf("MigrateTenantEncryption: %v", err)
	}
	got, err := home().GetVector(ctx, &service.GetVectorRequest{Namespace: "docs", ID: 7, IncludeMetadata: true})
	if err != nil || got.Metadata["note"] != vecMarker {
		t.Errorf("GetVector after the migration = %+v, %v; want the stored vector", got, err)
	}
	if err := f.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if hits := filesContaining(t, []byte(vecMarker), n.homeDir); len(hits) != 0 {
		t.Errorf("the vectors are readable on disk after the migration: %v", hits)
	}
}
