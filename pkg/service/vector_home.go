// Copyright (c) 2026 Jeremy Hahn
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

package service

import (
	"context"
	"errors"
	"time"

	api "github.com/jeremyhahn/go-qrdb/pkg/api"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// tenantVectorHomePrefix is the keyspace an isolated tenant's vectors occupy
// inside its home store.
const tenantVectorHomePrefix = "__vector/"

// TenantHomeResolver resolves a tenant's home store and reports whether the
// tenant is isolated (lives in a home) at all.
type TenantHomeResolver interface {
	tenant.StoreResolver
	tenant.HomeLocator
}

type tenantHomeResolverBox struct {
	resolver TenantHomeResolver
}

// tenantVectorHome is the cached vector view over one isolated tenant's home
// store.
type tenantVectorHome struct {
	kv kvstore.KVStore
	st *vector.KVVectorStorage
}

// SetTenantHomeResolver attaches the resolver that places an isolated
// tenant's vectors in its home store. A nil r detaches it, after which every
// non-system tenant is refused.
func (v *vectorService) SetTenantHomeResolver(r TenantHomeResolver) {
	v.homeMu.Lock()
	defer v.homeMu.Unlock()
	clear(v.homeStores)
	if r == nil {
		v.homes.Store(nil)
		return
	}
	v.homes.Store(&tenantHomeResolverBox{resolver: r})
}

// storageFor returns the vector store that holds tenantID's namespaces: the
// node-wide store for the system tenant and for tenants without a home, the
// tenant's home store under tenantVectorHomePrefix for an isolated tenant.
// A non-system tenant whose placement cannot be established is refused with
// *TenantVectorHomeError and never reaches the node-wide store.
func (v *vectorService) storageFor(ctx context.Context, tenantID string) (vector.Storage, error) {
	if tenantid.IsSystem(tenantID) {
		return v.storage, nil
	}
	box := v.homes.Load()
	if box == nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID}
	}
	inHome, err := box.resolver.InHome(ctx, tenantID)
	if err != nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID, Err: err}
	}
	if !inHome {
		return v.storage, nil
	}
	resolved, err := box.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID, Err: err}
	}
	if resolved == nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID, Err: vector.ErrInvalidConfig}
	}
	cacheable := kvstore.UsableAsMapKey(resolved)

	v.homeMu.Lock()
	defer v.homeMu.Unlock()
	if cached, ok := v.homeStores[tenantID]; ok && cacheable && cached.kv == resolved {
		// A seed that failed when the store was opened is retried here.
		v.seedHomeMetrics(ctx, tenantID, cached.st)
		return cached.st, nil
	}
	scoped, err := kvstore.NewNamespacedKVStore(resolved, tenantVectorHomePrefix)
	if err != nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID, Err: err}
	}
	st, err := vector.NewKVVectorStorage(scoped)
	if err != nil {
		return nil, &TenantVectorHomeError{TenantID: tenantID, Err: err}
	}
	if cacheable {
		v.homeStores[tenantID] = &tenantVectorHome{kv: resolved, st: st}
	} else {
		delete(v.homeStores, tenantID)
	}
	v.seedHomeMetrics(ctx, tenantID, st)
	return st, nil
}

// seedHomeMetrics seeds, once per tenant, the vector metrics from the
// namespaces a tenant's home store already holds: loadNamespaces reads only
// the node-local store, so after a restart a home-backed namespace would
// otherwise count from zero. It runs under homeMu, on the tenant's first
// home access, before any write of this process reaches that store.
func (v *vectorService) seedHomeMetrics(ctx context.Context, tenantID string, st vector.Storage) {
	if v.metrics == nil || v.homeSeeded[tenantID] {
		return
	}
	namespaces, err := st.ListNamespaces(ctx)
	if err != nil {
		// Unseeded: the next home access retries.
		return
	}
	v.homeSeeded[tenantID] = true
	for i := range namespaces {
		v.seedNamespaceMetrics(ctx, st, &namespaces[i])
	}
}

// storageForNamespace returns the store of the tenant a scoped namespace
// belongs to.
func (v *vectorService) storageForNamespace(ctx context.Context, scoped string) (vector.Storage, error) {
	tenantID, _ := unscopedNamespace(scoped)
	return v.storageFor(ctx, tenantID)
}

// generationStorage is a vector store that counts each namespace's writes,
// so a node can tell its cached index from one a write elsewhere outdated.
type generationStorage interface {
	vector.Storage
	Version(ctx context.Context, namespace string) (vector.NamespaceVersion, error)
}

// homeIndexGeneration is the home-store write generation a cached index
// reflects.
type homeIndexGeneration struct {
	index interfaces.HNSWIndex
	ver   vector.NamespaceVersion
}

// homeIndex returns scoped's index for a tenant whose vectors live in home,
// rebuilt from home when a write has advanced the namespace's generation past
// the cached one, on this node or another replica of the home.
func (v *vectorService) homeIndex(ctx context.Context, home generationStorage, scoped string) (interfaces.HNSWIndex, error) {
	ver, err := home.Version(ctx, scoped)
	if err != nil {
		if errors.Is(err, vector.ErrNamespaceNotFound) {
			// Deleted through another node: what this node cached for it is
			// released here, not kept until the process exits.
			v.forgetIndex(scoped)
		}
		return nil, homeReadError(scoped, err)
	}
	v.indexMu.RLock()
	index, cached := v.hnswIndexes[scoped]
	seen, known := v.homeGens[scoped]
	v.indexMu.RUnlock()
	// Reuse only an index built from exactly this incarnation and generation:
	// a delete+recreate changes the incarnation even when the generation
	// count happens to line up.
	if cached && known && seen.index == index && seen.ver == ver {
		return index, nil
	}
	build, err := v.newLazyBuild(ctx, home, scoped)
	if err != nil {
		return nil, homeReadError(scoped, err)
	}
	if err := v.scanIntoBuild(ctx, build, nil); err != nil {
		return nil, homeReadError(scoped, err)
	}
	built := build.index
	v.indexMu.Lock()
	if cur, ok := v.hnswIndexes[scoped]; ok {
		if seen, known := v.homeGens[scoped]; known && seen.index == cur &&
			seen.ver.Incarnation == ver.Incarnation && seen.ver.Generation >= ver.Generation {
			v.indexMu.Unlock()
			return cur, nil
		}
	}
	if v.homeGens == nil {
		v.homeGens = make(map[string]homeIndexGeneration)
	}
	v.hnswIndexes[scoped] = built
	v.homeGens[scoped] = homeIndexGeneration{index: built, ver: ver}
	v.indexMu.Unlock()
	// The rebuilt index replaces the one the index-size gauge measured.
	v.refreshIndexSizeMetric(scoped)
	return built, nil
}

// forgetIndex releases everything this node caches for the scoped namespace:
// its HNSW index and the home generation that index reflects. Both go under
// indexMu together, because homeGens holds the built index as strongly as
// hnswIndexes does; deleting only one keeps the whole graph reachable.
func (v *vectorService) forgetIndex(scoped string) {
	v.indexMu.Lock()
	delete(v.hnswIndexes, scoped)
	delete(v.homeGens, scoped)
	v.indexMu.Unlock()
}

// homeReadError turns a failure to read scoped's version or vectors from its
// tenant's home store into a TenantVectorHomeError, so a search reports it
// instead of answering with no results. A namespace the home does not hold,
// a stored geometry the service refuses and an index it cannot construct
// are not read failures and keep their own errors.
func homeReadError(scoped string, err error) error {
	if errors.Is(err, vector.ErrNamespaceNotFound) {
		return err
	}
	if _, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*api.OperationFailedError](err); ok {
		return err
	}
	tenantID, _ := unscopedNamespace(scoped)
	return &TenantVectorHomeError{TenantID: tenantID, Err: err}
}

// homeIndexStep is a write's local index mutation: the insert or delete it
// makes on the namespace's cached HNSW index.
type homeIndexStep func(index interfaces.HNSWIndex) error

// noteHomeWrite settles the cached index of a home namespace after this
// node's own storage write, and reports whether st is a home store (the
// caller then makes no index mutation of its own). Under the same indexMu
// lock as the generation step, it applies step to the cached index and
// moves the cached generation forward only when that index is the one the
// generation was recorded for and the write is exactly the next generation
// of the same incarnation. The generation is the one this write committed
// (rec, filled in by the store's guarded commit), never a later Version
// read: another node's write may already have advanced the namespace past
// it, and marking the index with that newer generation would hide the other
// write from every later search. Anything else -- another node's write came
// between, a search rebuilt the index for a newer generation, no commit
// record or more than one commit, no step, or a step that fails -- drops the
// cached index, so the next search rebuilds it from the store; a delayed
// local mutation never lands in an index built for a newer generation. A
// non-home store is left to the caller's own index path.
func (v *vectorService) noteHomeWrite(ctx context.Context, st vector.Storage, scoped string, rec *vector.CommitRecord, step homeIndexStep) bool {
	if _, ok := st.(generationStorage); !ok || st == v.storage {
		return false
	}
	if hook := v.homeWriteHook; hook != nil {
		hook(scoped)
	}
	v.indexMu.Lock()
	defer v.indexMu.Unlock()
	seen, known := v.homeGens[scoped]
	cur, cached := v.hnswIndexes[scoped]
	if rec != nil && rec.Commits == 1 && step != nil && known && cached && seen.index == cur &&
		seen.ver.Incarnation == rec.Version.Incarnation && seen.ver.Generation+1 == rec.Version.Generation {
		err := step(cur)
		if err == nil {
			seen.ver = rec.Version
			v.homeGens[scoped] = seen
			return true
		}
		if v.logger != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": scoped,
				"error":     err,
			}).Warn("home vector index step failed; the index is rebuilt on the next search")
		}
	}
	delete(v.hnswIndexes, scoped)
	delete(v.homeGens, scoped)
	return true
}

// writeHome runs write on the namespace's store and, for a home store,
// settles the cached index with step (noteHomeWrite). home reports that the
// index was settled here, so the caller skips its own index mutation.
func (v *vectorService) writeHome(ctx context.Context, scoped string, write func(context.Context, vector.Storage) error, step homeIndexStep) (home bool, err error) {
	st, err := v.storageForNamespace(ctx, scoped)
	if err != nil {
		return false, err
	}
	rec := &vector.CommitRecord{}
	if err := write(vector.WithCommitRecord(ctx, rec), st); err != nil {
		return false, err
	}
	return v.noteHomeWrite(ctx, st, scoped, rec, step), nil
}

// writeVectors runs a vector write through the routed store and reports
// whether it was a home namespace's write whose index step was settled
// under the generation lock (writeHome); a non-routed store is never home.
func (v *vectorService) writeVectors(ctx context.Context, scoped string, write func(context.Context, vector.Storage) error, step homeIndexStep) (home bool, err error) {
	if _, ok := v.routed.(*tenantRoutedVectorStorage); ok {
		return v.writeHome(ctx, scoped, write, step)
	}
	return false, write(ctx, v.routed)
}

// refuseRaftIsolatedHome refuses (*RaftVectorIsolatedHomeError) a write a
// service built WithRaftNode would propose to its fixed vector shard when
// scoped's tenant has an isolated home: the shard's log is the shared,
// node-keyed WAL. A home lookup that fails refuses the write with its
// error. A service without a raft node writes through the home and is not
// refused.
func (v *vectorService) refuseRaftIsolatedHome(ctx context.Context, scoped string) error {
	if v.raftNode == nil {
		return nil
	}
	st, err := v.storageForNamespace(ctx, scoped)
	if err != nil {
		return err
	}
	if st != v.storage {
		tenantID, _ := unscopedNamespace(scoped)
		return &RaftVectorIsolatedHomeError{TenantID: tenantID}
	}
	return nil
}

// guardedVectorWriter is a vector store whose writes are guarded commits
// against the stored namespace incarnation and generation
// (vector.KVVectorStorage: every tenant home store), so a write can be
// bound to what it validated or read, on whichever replica it runs.
type guardedVectorWriter interface {
	UpsertVectorCheckedCreated(ctx context.Context, namespace string, vec *vector.VectorValue, check func(*vector.NamespaceInfo) error) (bool, error)
	BatchUpsertVectorsChecked(ctx context.Context, namespace string, vecs []*vector.VectorValue, check func(*vector.NamespaceInfo) error) error
	UpdateVector(ctx context.Context, namespace string, id uint64, update func(*vector.VectorValue) (*vector.VectorValue, error)) (*vector.VectorValue, error)
}

// upsertVectorChecked writes vec to the namespace's store. On a guarded
// store check runs on the namespace record of the incarnation the write
// commits to, in the same commit, so a delete and re-create after the
// caller's validation cannot receive the write. Another store has only
// this node's writers, whom the caller's writeMu already orders after its
// validation.
//
// On a guarded store the commit also decides whether the ID was new
// (decided, created): another node sharing the home store may write the
// same ID between this node's read and its commit, so only the commit
// knows. On another store decided is false and the caller's own read under
// writeMu stands.
func (v *vectorService) upsertVectorChecked(ctx context.Context, scoped string, vec *vector.VectorValue, check func(*vector.NamespaceInfo) error, step homeIndexStep) (home, created, decided bool, err error) {
	home, err = v.writeHome(ctx, scoped, func(ctx context.Context, st vector.Storage) error {
		if g, ok := st.(guardedVectorWriter); ok {
			c, gerr := g.UpsertVectorCheckedCreated(ctx, scoped, vec, check)
			created, decided = c, gerr == nil
			return gerr
		}
		return st.UpsertVector(ctx, scoped, vec)
	}, step)
	if err != nil {
		return false, false, false, err
	}
	return home, created, decided, nil
}

// batchUpsertVectorsChecked is upsertVectorChecked for a batch: on a guarded
// store check judges the namespace record the batch commits to, under the
// same guard as the write.
func (v *vectorService) batchUpsertVectorsChecked(ctx context.Context, scoped string, vecs []*vector.VectorValue, check func(*vector.NamespaceInfo) error, step homeIndexStep) (home bool, err error) {
	return v.writeHome(ctx, scoped, func(ctx context.Context, st vector.Storage) error {
		if g, ok := st.(guardedVectorWriter); ok {
			return g.BatchUpsertVectorsChecked(ctx, scoped, vecs, check)
		}
		return st.BatchUpsertVectors(ctx, scoped, vecs)
	}, step)
}

// updateStoredVector runs update as one read-modify-write of the stored
// vector id when the namespace's store is guarded, so concurrent updates
// on different replicas of a home store all survive. guarded is false,
// and nothing is written, on another store.
func (v *vectorService) updateStoredVector(ctx context.Context, scoped string, id uint64, update func(*vector.VectorValue) (*vector.VectorValue, error)) (stored *vector.VectorValue, guarded bool, err error) {
	st, err := v.storageForNamespace(ctx, scoped)
	if err != nil {
		return nil, true, err
	}
	g, ok := st.(guardedVectorWriter)
	// The node-local store under Raft is written by the state machine, in
	// log order, never directly.
	if !ok || (v.raftNode != nil && st == v.storage) {
		return nil, false, nil
	}
	stored, err = g.UpdateVector(ctx, scoped, id, update)
	if err != nil {
		return nil, true, err
	}
	// No index step: the caller's index path runs after this returns, so
	// the cached home index is dropped and rebuilt on the next search.
	v.noteHomeWrite(ctx, st, scoped, nil, nil)
	return stored, true, nil
}

// tenantRoutedVectorStorage is the vector.Storage the service's request paths
// use: each call goes to the store of the namespace's tenant.
type tenantRoutedVectorStorage struct {
	v *vectorService
}

var _ vector.Storage = (*tenantRoutedVectorStorage)(nil)

func (r *tenantRoutedVectorStorage) UpsertVector(ctx context.Context, namespace string, vec *vector.VectorValue) error {
	_, err := r.v.writeHome(ctx, namespace, func(ctx context.Context, st vector.Storage) error {
		return st.UpsertVector(ctx, namespace, vec)
	}, nil)
	return err
}

func (r *tenantRoutedVectorStorage) GetVector(ctx context.Context, namespace string, id uint64) (*vector.VectorValue, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.GetVector(ctx, namespace, id)
}

func (r *tenantRoutedVectorStorage) DeleteVector(ctx context.Context, namespace string, id uint64) error {
	_, err := r.v.writeHome(ctx, namespace, func(ctx context.Context, st vector.Storage) error {
		return st.DeleteVector(ctx, namespace, id)
	}, nil)
	return err
}

func (r *tenantRoutedVectorStorage) BatchUpsertVectors(ctx context.Context, namespace string, vecs []*vector.VectorValue) error {
	_, err := r.v.writeHome(ctx, namespace, func(ctx context.Context, st vector.Storage) error {
		return st.BatchUpsertVectors(ctx, namespace, vecs)
	}, nil)
	return err
}

func (r *tenantRoutedVectorStorage) BatchDeleteVectors(ctx context.Context, namespace string, ids []uint64) error {
	_, err := r.v.writeHome(ctx, namespace, func(ctx context.Context, st vector.Storage) error {
		return st.BatchDeleteVectors(ctx, namespace, ids)
	}, nil)
	return err
}

func (r *tenantRoutedVectorStorage) ScanByMetadata(ctx context.Context, namespace, field, value string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.ScanByMetadata(ctx, namespace, field, value, opts)
}

func (r *tenantRoutedVectorStorage) ScanByMultipleFilters(ctx context.Context, namespace string, filters []vector.MetadataFilter, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.ScanByMultipleFilters(ctx, namespace, filters, opts)
}

func (r *tenantRoutedVectorStorage) ScanNamespace(ctx context.Context, namespace string, opts *vector.ScanOptions) ([]*vector.VectorValue, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.ScanNamespace(ctx, namespace, opts)
}

func (r *tenantRoutedVectorStorage) CreateNamespace(ctx context.Context, info *vector.NamespaceInfo) error {
	if info == nil {
		return vector.ErrInvalidNamespace
	}
	st, err := r.v.storageForNamespace(ctx, info.Name)
	if err != nil {
		return err
	}
	return st.CreateNamespace(ctx, info)
}

func (r *tenantRoutedVectorStorage) UpdateNamespace(ctx context.Context, namespace string, update *vector.NamespaceUpdate) (bool, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return false, err
	}
	return st.UpdateNamespace(ctx, namespace, update)
}

func (r *tenantRoutedVectorStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return err
	}
	return st.DeleteNamespace(ctx, namespace)
}

// ListNamespaces lists the namespaces of the store the caller's tenant uses.
func (r *tenantRoutedVectorStorage) ListNamespaces(ctx context.Context) ([]vector.NamespaceInfo, error) {
	st, err := r.v.storageFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return nil, err
	}
	return st.ListNamespaces(ctx)
}

func (r *tenantRoutedVectorStorage) GetNamespaceInfo(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.GetNamespaceInfo(ctx, namespace)
}

func (r *tenantRoutedVectorStorage) GetStats(ctx context.Context, namespace string) (*vector.NamespaceStats, error) {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return st.GetStats(ctx, namespace)
}

func (r *tenantRoutedVectorStorage) NextID(namespace string) (uint64, error) {
	st, err := r.v.storageForNamespace(context.Background(), namespace)
	if err != nil {
		return 0, err
	}
	return st.NextID(namespace)
}

func (r *tenantRoutedVectorStorage) BatchAllocateIDs(namespace string, count int) ([]uint64, error) {
	st, err := r.v.storageForNamespace(context.Background(), namespace)
	if err != nil {
		return nil, err
	}
	return st.BatchAllocateIDs(namespace, count)
}

func (r *tenantRoutedVectorStorage) Compact(ctx context.Context, namespace string) error {
	st, err := r.v.storageForNamespace(ctx, namespace)
	if err != nil {
		return err
	}
	return st.Compact(ctx, namespace)
}

// CleanupTombstones applies to the node-wide store; a home store has none.
func (r *tenantRoutedVectorStorage) CleanupTombstones(ctx context.Context, olderThan time.Duration) error {
	return r.v.storage.CleanupTombstones(ctx, olderThan)
}

// retiredSweeper is a store that can finish the pending sweeps of
// namespaces already removed from its registry (vector.KVVectorStorage).
type retiredSweeper interface {
	SweepRetiredUnder(ctx context.Context, namespacePrefix string) error
}

// SweepRetiredUnder finishes the pending namespace-delete sweeps under
// namespacePrefix in the store the caller's tenant uses. A store that
// deletes a namespace and its vectors in one batch has none to finish.
func (r *tenantRoutedVectorStorage) SweepRetiredUnder(ctx context.Context, namespacePrefix string) error {
	st, err := r.v.storageFor(ctx, tenant.FromContext(ctx))
	if err != nil {
		return err
	}
	if sw, ok := st.(retiredSweeper); ok {
		return sw.SweepRetiredUnder(ctx, namespacePrefix)
	}
	return nil
}

// Close closes nothing: the service owns the node-wide store and a home store
// belongs to its tenant.
func (r *tenantRoutedVectorStorage) Close() error { return nil }
