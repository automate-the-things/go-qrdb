package server

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// homeDataNode is one node's REST registry over real barrier-tenant homes,
// in one mode: the system shard it must never write a tenant's data to, each
// tenant's raw home bundle and data root, and the per-tenant vector stores.
type homeDataNode struct {
	r       *restServiceRegistry
	system  service.KVServicer
	home    func(t *testing.T, tenantID string) *DatabaseServices
	roots   map[string]string
	vectors *TenantVectors
}

// newHomeSystemShard returns a real store standing for the system shard,
// registered as the node's shared default database.
func newHomeSystemShard(t *testing.T) (*DatabaseServiceRegistry, service.KVServicer) {
	t.Helper()
	storage := memorystorage.NewStorage()
	t.Cleanup(func() { _ = storage.Close() })
	system := service.NewBackendKVService(database.NewStandaloneBackend(storage))
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default", KV: system, Collection: service.NewCollectionService(system)})
	return reg, system
}

// newStandaloneHomeDataNode serves ids from their local home engines, each
// at its own data root under its own barrier, with no Raft group.
func newStandaloneHomeDataNode(t *testing.T, ids ...string) *homeDataNode {
	t.Helper()
	reg := homeTestRegistry(t, ids...)
	root := t.TempDir()
	homes, vectors := newTestHomes(t, reg, root, 8)
	dbReg, system := newHomeSystemShard(t)
	r := newRESTRegistry(dbReg, reg, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}),
		WithSharedSQLDefaultDatabase("sql"),
		withLocalHomeEngines(homes), withTenantVectors(vectors))
	roots := map[string]string{}
	for _, id := range ids {
		roots[id] = filepath.Join(root, id)
	}
	return &homeDataNode{
		r: r, system: system, roots: roots, vectors: vectors,
		home: func(t *testing.T, id string) *DatabaseServices {
			t.Helper()
			return mustServices(t, homes, id)
		},
	}
}

// newRaftHomeDataNode serves ids from their home groups on a real Raft host,
// each group's log and store under the tenant's own barrier and data root.
func newRaftHomeDataNode(t *testing.T, ids ...string) *homeDataNode {
	t.Helper()
	f, vectors, reg, roots := raftTestHomes(t, ids...)
	dbReg, system := newHomeSystemShard(t)
	r := newRESTRegistry(dbReg, reg, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}),
		WithSharedSQLDefaultDatabase("sql"),
		withRaftBackendFactory(f), withTenantVectors(vectors))
	return &homeDataNode{
		r: r, system: system, roots: roots, vectors: vectors,
		home: func(t *testing.T, id string) *DatabaseServices {
			t.Helper()
			s, err := f.Services(context.Background(), id, database.TenantHomeName)
			if err != nil {
				t.Fatalf("home group of %s: %v", id, err)
			}
			return s
		},
	}
}

// forEachHomeMode runs fn against a standalone node and a Raft node, each
// serving the barrier tenants ids.
func forEachHomeMode(t *testing.T, fn func(t *testing.T, n *homeDataNode), ids ...string) {
	t.Run("standalone", func(t *testing.T) { fn(t, newStandaloneHomeDataNode(t, ids...)) })
	t.Run("raft", func(t *testing.T) { fn(t, newRaftHomeDataNode(t, ids...)) })
}

// listKeys lists every key of kv.
func listKeys(t *testing.T, kv service.KVServicer) []string {
	t.Helper()
	keys, err := kv.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	sort.Strings(keys)
	return keys
}

// requireNoTenantResidue fails when the system shard holds any key of ids.
func requireNoTenantResidue(t *testing.T, n *homeDataNode, ids ...string) {
	t.Helper()
	for _, k := range listKeys(t, n.system) {
		for _, id := range ids {
			if strings.HasPrefix(k, id+"/") || strings.Contains(k, "/"+id+"/") {
				t.Errorf("system shard holds tenant %s key %q", id, k)
			}
		}
	}
}

func TestResolve_BarrierTenantServedFromHome_StandaloneAndRaft(t *testing.T) {
	ids := []string{"acme", "beta"}
	forEachHomeMode(t, func(t *testing.T, n *homeDataNode) {
		for _, id := range ids {
			ctx := tenantCtx(id)
			for _, db := range []string{"default", "sql"} {
				svcs, err := n.r.resolve(id, db)
				if err != nil {
					t.Fatalf("resolve(%s, %s): %v", id, db, err)
				}
				if svcs.Placement == service.StorePlacementShared {
					t.Fatalf("resolve(%s, %s) placement = shared", id, db)
				}
				if err := svcs.KV.Put(ctx, "k", []byte(id+"/"+db)); err != nil {
					t.Fatalf("Put(%s, %s): %v", id, db, err)
				}
				if _, err := svcs.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Name: "users", Database: db}); err != nil {
					t.Fatalf("CreateCollection(%s, %s): %v", id, db, err)
				}
				if _, err := svcs.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{Collection: "users", Database: db, Document: map[string]interface{}{"owner": id}}); err != nil {
					t.Fatalf("InsertDocument(%s, %s): %v", id, db, err)
				}
			}
		}

		for _, id := range ids {
			ctx := tenantCtx(id)
			// Each database reads back its own value, through the resolver
			// and from the raw home store at the database's namespace.
			for _, db := range []string{"default", "sql"} {
				kv, err := n.r.KVService(id, db)
				if err != nil {
					t.Fatalf("KVService(%s, %s): %v", id, db, err)
				}
				if got, err := kv.Get(ctx, "k"); err != nil || string(got) != id+"/"+db {
					t.Fatalf("Get(%s, %s) = %q, %v", id, db, got, err)
				}
				raw, err := n.home(t, id).KV.Get(ctx, tenant.ComposeNamespace(id, db)+"k")
				if err != nil || string(raw) != id+"/"+db {
					t.Fatalf("home store of %s at %s = %q, %v", id, db, raw, err)
				}
			}
			// A tenant's home holds none of the other tenant's keys.
			for _, k := range listKeys(t, n.home(t, id).KV) {
				for _, other := range ids {
					if other != id && strings.HasPrefix(k, other+"/") {
						t.Errorf("home of %s holds %s key %q", id, other, k)
					}
				}
			}
		}
		requireNoTenantResidue(t, n, ids...)
		if keys := listKeys(t, n.system); len(keys) != 0 {
			t.Errorf("system shard keys after tenant writes = %q, want none", keys)
		}
	}, ids...)
}

func TestResolve_HomeDatabaseKeysDisjointFromIdentityRecords(t *testing.T) {
	// Identity records the home store holds beside the databases.
	identity := map[string]string{
		"__sys:auth/users/alice":      "user",
		"__sys:credentials/c1":        "credential",
		"__sys:abac_policy/p1":        "policy",
		"__sys:auth/factorsets/alice": "factors",
	}
	forEachHomeMode(t, func(t *testing.T, n *homeDataNode) {
		ctx := tenantCtx("acme")
		home := n.home(t, "acme")
		for k, v := range identity {
			if err := home.KV.Put(ctx, k, []byte(v)); err != nil {
				t.Fatalf("home Put(%s): %v", k, err)
			}
		}
		// A database caller writing the identity record keys, and listing
		// everything, reaches only its own namespace.
		kv, err := n.r.KVService("acme", "default")
		if err != nil {
			t.Fatalf("KVService: %v", err)
		}
		for k := range identity {
			if err := kv.Put(ctx, k, []byte("overwrite")); err != nil {
				t.Fatalf("Put(%s): %v", k, err)
			}
		}
		listed, err := kv.ListAll(ctx, "")
		if err != nil {
			t.Fatalf("ListAll: %v", err)
		}
		if len(listed) != len(identity) {
			t.Fatalf("database lists %q, want only its own %d keys", listed, len(identity))
		}
		for k, v := range identity {
			got, err := home.KV.Get(ctx, k)
			if err != nil || string(got) != v {
				t.Fatalf("identity record %s = %q, %v; want %q", k, got, err, v)
			}
		}
		// Every home key is either an identity record or in a database
		// namespace, never both.
		for _, k := range listKeys(t, home.KV) {
			_, isIdentity := identity[k]
			inDatabase := strings.HasPrefix(k, "acme/")
			if isIdentity == inDatabase {
				t.Errorf("home key %q: identity=%v database=%v", k, isIdentity, inDatabase)
			}
		}
		// A tenant ID cannot hold the separator an identity key starts with.
		if err := tenant.ValidateTenantIDShape("__sys:auth"); err == nil {
			t.Fatal("tenant ID \"__sys:auth\" accepted: database namespaces could reach identity records")
		}
	}, "acme")
}

func TestResolve_VectorsInTenantStore(t *testing.T) {
	ids := []string{"acme", "beta"}
	forEachHomeMode(t, func(t *testing.T, n *homeDataNode) {
		for _, id := range ids {
			ctx := tenantCtx(id)
			vec, err := n.r.VectorService(id, "default")
			if err != nil {
				t.Fatalf("VectorService(%s): %v", id, err)
			}
			if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
				t.Fatalf("CreateNamespace(%s): %v", id, err)
			}
			if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "emb", ID: 7, Vector: []float32{1, 0}}); err != nil {
				t.Fatalf("UpsertVector(%s): %v", id, err)
			}
		}
		for _, id := range ids {
			ctx := tenantCtx(id)
			// The vector is in the tenant's own store, at its database's
			// namespace, and that store holds no other tenant's namespace.
			own := n.vectors.Service(id)
			got, err := own.GetVector(ctx, &service.GetVectorRequest{Namespace: tenant.ComposeNamespace(id, "default") + "emb", ID: 7})
			if err != nil || !got.Found {
				t.Fatalf("tenant store of %s: GetVector = %+v, %v", id, got, err)
			}
			list, err := own.ListNamespaces(ctx, &service.ListNamespacesRequest{})
			if err != nil {
				t.Fatalf("ListNamespaces(%s): %v", id, err)
			}
			for _, ns := range list.Namespaces {
				if !strings.HasPrefix(ns.Namespace, id+"/") {
					t.Errorf("vector store of %s holds namespace %q", id, ns.Namespace)
				}
			}
			// On disk the store is under the tenant's data root.
			if _, err := os.Stat(filepath.Join(n.roots[id], "vector")); err != nil {
				t.Errorf("vector store of %s not under its data root: %v", id, err)
			}
		}
		requireNoTenantResidue(t, n, ids...)
	}, ids...)
}

// TestRAGBinding_BarrierTenantVectorsInTenantStore: the RAG pipeline's
// vectors are resolved per call through the node's registry (RAGBinding,
// bound by the server at start), so a barrier tenant's RAG vectors land in
// its own vector store (TenantVectors), never the node's, standalone and
// Raft alike.
func TestRAGBinding_BarrierTenantVectorsInTenantStore(t *testing.T) {
	ids := []string{"acme", "beta"}
	forEachHomeMode(t, func(t *testing.T, n *homeDataNode) {
		binding := service.NewRAGBinding()
		binding.Bind(n.r)
		for i, id := range ids {
			ctx := tenant.WithDatabase(tenant.WithTenantID(tenantCtx(id), id), "default")
			vec, err := binding.Vector(ctx)
			if err != nil {
				t.Fatalf("RAG vector service of %s: %v", id, err)
			}
			if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "rag", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
				t.Fatalf("CreateNamespace(%s): %v", id, err)
			}
			if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "rag", ID: uint64(i + 1), Vector: []float32{1, 0}}); err != nil {
				t.Fatalf("UpsertVector(%s): %v", id, err)
			}
		}
		for i, id := range ids {
			ctx := tenant.WithTenantID(tenantCtx(id), id)
			got, err := n.vectors.Service(id).GetVector(ctx, &service.GetVectorRequest{Namespace: tenant.ComposeNamespace(id, "default") + "rag", ID: uint64(i + 1)})
			if err != nil || !got.Found {
				t.Fatalf("tenant store of %s: GetVector = %+v, %v", id, got, err)
			}
		}
		requireNoTenantResidue(t, n, ids...)
	}, ids...)
}

// The registry fails closed for a barrier tenant on a node that wires no
// home: the tenant's data never falls through to the shared store.
func TestResolve_BarrierTenantWithoutHomeFailsClosed(t *testing.T) {
	dbReg, system := newHomeSystemShard(t)
	reg := homeTestRegistry(t, "acme")
	r := newRESTRegistry(dbReg, reg, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}))
	if _, err := r.KVService("acme", "default"); err == nil {
		t.Fatal("KVService(acme) with no home wired succeeded; want IsolationBackendUnavailableError")
	}
	if keys := listKeys(t, system); len(keys) != 0 {
		t.Fatalf("system shard keys = %q, want none", keys)
	}
}
