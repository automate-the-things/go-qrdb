// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// ---------------------------------------------------------------------------
// In-memory KV service for collection tests
// ---------------------------------------------------------------------------

type memoryKVSvc struct {
	mu   *sync.RWMutex
	data map[string][]byte

	// ns is the composite "<tenant>/<db>/" namespace this view resolves every
	// key through, or "" for the raw store. See view.
	ns string
}

// Compile-time check: the double is what CollectionService takes.
var _ kvService = (*memoryKVSvc)(nil)

func newMemoryKVSvc() *memoryKVSvc {
	return &memoryKVSvc{mu: new(sync.RWMutex), data: make(map[string][]byte)}
}

// resolvedTenant and resolvedDatabase name the (tenant, database) pair
// newResolvedKVSvc resolves through. A test that needs a raw key reads it back
// through rawKeys rather than spelling the prefix out.
const (
	resolvedTenant   = "acme"
	resolvedDatabase = "db"
)

// newResolvedKVSvc returns the KV service a service under test is handed in
// production: a view of a store shared with other databases, resolved through
// the composite "<tenant>/<db>/" namespace. newMemoryKVSvc is the RAW store,
// for a test of the store itself or of a teardown that has to find several
// databases' keys in it.
//
// Every service the server builds -- the collection service, the sequence
// service -- is built over the per-(tenant, database) view applyComposite
// produces, never over the bare engine. A fixture built over the bare store
// models the pre-#441 server, and a test written against it measures a layout
// nothing runs (go-qrdb#489).
func newResolvedKVSvc() *memoryKVSvc {
	return newMemoryKVSvc().view(resolvedTenant, resolvedDatabase)
}

// view returns a second window onto the same store resolved through the
// composite namespace of (tenantID, db): it prepends "<tenant>/<db>/" to every
// key and strips it off every enumeration, which is the whole of what
// pkg/server's registry-resolved wrapper does that a service's behaviour can
// depend on.
func (m *memoryKVSvc) view(tenantID, db string) *memoryKVSvc {
	return &memoryKVSvc{mu: m.mu, data: m.data, ns: tenant.ComposeNamespace(tenantID, db)}
}

// guardRefusal evaluates the write guard ctx carries the way the state
// machine evaluates an OpGuarded command: against the raw store, in the same
// critical section as the write, so a refused write applies nothing. The
// caller holds m.mu.
func (m *memoryKVSvc) guardRefusal(ctx context.Context) error {
	guard := WriteGuardFrom(ctx)
	if guard.IsZero() {
		return nil
	}
	payload, err := guard.wrap([]byte("write"))
	if err != nil {
		return err
	}
	compares, _, err := protocol.DecodeGuarded(payload[1:])
	if err != nil {
		return err
	}
	refusedKey, ok, err := protocol.EvaluateGuard(compares, func(key []byte) ([]byte, error) {
		return m.data[string(key)], nil
	})
	if err != nil || ok {
		return err
	}
	return guardRefusalError(refusedKey)
}

// rawKeys returns every key in the underlying store, whichever view asks and
// whatever its namespace, sorted and unguarded. It is how a test asserts WHERE
// a write landed.
func (m *memoryKVSvc) rawKeys(prefix string) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var keys []string
	for k := range m.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func (m *memoryKVSvc) Put(ctx context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return err
	}
	cp := make([]byte, len(value))
	copy(cp, value)
	m.data[m.ns+key] = cp
	return nil
}

// PutIfAbsent is GENUINELY atomic in this double: the check and the write are
// one critical section under the same mutex every other write takes.
//
// A double that reported "stored" from an unguarded map write would make a
// concurrency test assert the defect is correct -- the failure mode that has
// now landed three times in this repo (go-qrdb#489). The real backends
// (database.StandaloneBackend, the Raft state machine) are exactly this
// strong, so the double is not stronger than production either.
func (m *memoryKVSvc) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return false, err
	}
	if _, occupied := m.data[m.ns+key]; occupied {
		return false, nil
	}
	cp := make([]byte, len(value))
	copy(cp, value)
	m.data[m.ns+key] = cp
	return true, nil
}

// CompareAndSwap replaces key's value only when it holds exactly expected.
// An absent key matches nothing, as in every KVServicer.
func (m *memoryKVSvc) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return false, err
	}
	current, present := m.data[m.ns+key]
	if !present || !bytes.Equal(current, expected) {
		return false, nil
	}
	cp := make([]byte, len(next))
	copy(cp, next)
	m.data[m.ns+key] = cp
	return true, nil
}

// CompareAndDelete removes key only when it holds exactly expected.
func (m *memoryKVSvc) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return false, err
	}
	current, present := m.data[m.ns+key]
	if !present || !bytes.Equal(current, expected) {
		return false, nil
	}
	delete(m.data, m.ns+key)
	return true, nil
}

func (m *memoryKVSvc) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[m.ns+key]
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, nil
}

func (m *memoryKVSvc) Delete(ctx context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return err
	}
	delete(m.data, m.ns+key)
	return nil
}

func (m *memoryKVSvc) DeleteRange(ctx context.Context, start, end []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.guardRefusal(ctx); err != nil {
		return err
	}
	for key := range m.data {
		if key < string(start) {
			continue
		}
		if len(end) > 0 && key >= string(end) {
			continue
		}
		delete(m.data, key)
	}
	return nil
}

// List is the USER-FACING enumeration and applies the internal-key discovery
// guard, exactly as every production KVServicer does.
//
// The guard is here deliberately, and it was added after a double WITHOUT it
// let a defect through review (go-qrdb#412). The reclamation that drops a
// database enumerates prefixes under "ts:", whose keys the guard strips: on
// this double the reclamation saw them and deleted them, on the real
// *KVService it saw an empty list, deleted nothing, and reported the drop a
// success. The test was checking the change's arithmetic against its own
// assumptions.
//
// A double that stands in for a service whose real implementation TRANSFORMS
// its results has to transform them the same way, or it is narrower than
// production in precisely the dimension the caller depends on.
func (m *memoryKVSvc) List(_ context.Context, prefix string) ([]string, error) {
	return FilterInternalKeys(m.listAll(prefix), prefix), nil
}

// ListAll is the unfiltered enumeration, matching KVServicer.ListAll.
func (m *memoryKVSvc) ListAll(_ context.Context, prefix string) ([]string, error) {
	return m.listAll(prefix), nil
}

// listAll returns every key under prefix, sorted, with no guard applied. It is
// the shared half of List and ListAll so the two cannot differ in anything but
// the filter.
func (m *memoryKVSvc) listAll(prefix string) []string {
	keys := m.rawKeys(m.ns + prefix)
	for i, k := range keys {
		keys[i] = strings.TrimPrefix(k, m.ns)
	}
	return keys
}

// Scan applies the internal-key guard for the reason List does.
func (m *memoryKVSvc) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make(map[string][]byte)
	for k, v := range m.data {
		if strings.HasPrefix(k, m.ns+prefix) {
			cp := make([]byte, len(v))
			copy(cp, v)
			result[strings.TrimPrefix(k, m.ns)] = cp
		}
	}
	return FilterInternalMap(result, prefix), nil
}

func (m *memoryKVSvc) PutWithMode(ctx context.Context, key string, value []byte, _ writemode.Mode) error {
	return m.Put(ctx, key, value)
}

func (m *memoryKVSvc) DeleteWithMode(ctx context.Context, key string, _ writemode.Mode) error {
	return m.Delete(ctx, key)
}

func (m *memoryKVSvc) GetWithConsistency(ctx context.Context, key string, _ consistency.ReadOptions) ([]byte, error) {
	return m.Get(ctx, key)
}

func (m *memoryKVSvc) ListWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) ([]string, error) {
	return m.List(ctx, prefix)
}

func (m *memoryKVSvc) ScanWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return m.Scan(ctx, prefix)
}

// ---------------------------------------------------------------------------
// In-memory index service for collection tests
// ---------------------------------------------------------------------------

type memoryIndexSvc struct {
	mu      sync.Mutex
	indexes map[string]index.IndexConfig // keyed by index name
	// dropped records every name passed to DropIndex, in call order, so a
	// test can assert WHICH indexes a lifecycle operation tore down and not
	// merely that the catalog ended up empty.
	dropped []string
}

func newMemoryIndexSvc() *memoryIndexSvc {
	return &memoryIndexSvc{indexes: make(map[string]index.IndexConfig)}
}

// CreateIndex mirrors the apply path: a name that already exists is an
// idempotent no-op for its own owner (the existing definition wins) and an
// ownership refusal for anybody else (go-qrdb#426).
func (m *memoryIndexSvc) CreateIndex(_ context.Context, name, _ string, config index.IndexConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing, ok := m.indexes[name]; ok {
		return index.CheckCreateOwner(name, existing.Owner, config.Owner)
	}
	m.indexes[name] = config
	return nil
}

func (m *memoryIndexSvc) DropIndex(_ context.Context, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropped = append(m.dropped, name)
	delete(m.indexes, name)
	return nil
}

// DropOwnedIndex mirrors the apply path's owner-checked drop: an absent index
// is success, another owner's is refused and left in place.
func (m *memoryIndexSvc) DropOwnedIndex(_ context.Context, name, owner string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropped = append(m.dropped, name)
	existing, ok := m.indexes[name]
	if !ok {
		return nil
	}
	if err := index.CheckDropOwner(name, existing.Owner, true, owner); err != nil {
		return err
	}
	delete(m.indexes, name)
	return nil
}

// names returns the index names currently in the catalog, sorted.
func (m *memoryIndexSvc) names() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.indexes))
	for name := range m.indexes {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// dropCalls returns the names passed to DropIndex, in call order.
func (m *memoryIndexSvc) dropCalls() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.dropped...)
}

func newTestCollectionService() *CollectionService {
	return NewCollectionService(newResolvedKVSvc())
}

func newTestCollectionServiceWithIndex() (*CollectionService, *memoryIndexSvc) {
	idxSvc := newMemoryIndexSvc()
	return NewCollectionServiceWithIndex(newResolvedKVSvc(), idxSvc), idxSvc
}

// ---------------------------------------------------------------------------
// CreateCollection tests
// ---------------------------------------------------------------------------

func TestCollectionService_CreateCollection(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
	})
	require.NoError(t, err)
	assert.Equal(t, "users", info.Name)
	assert.Equal(t, "mydb", info.Database)
	assert.Equal(t, IDStrategyUnixNano, info.IDStrategy)
	assert.NotZero(t, info.CreatedAt)
}

func TestCollectionService_CreateCollection_WithIncrement(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:       "orders",
		Database:   "mydb",
		IDStrategy: IDStrategyIncrement,
	})
	require.NoError(t, err)
	assert.Equal(t, IDStrategyIncrement, info.IDStrategy)
}

func TestCollectionService_CreateCollection_WithFieldHash(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:       "users",
		Database:   "mydb",
		IDStrategy: IDStrategyFieldHash,
		FieldHash:  "email",
	})
	require.NoError(t, err)
	assert.Equal(t, IDStrategyFieldHash, info.IDStrategy)
	assert.Equal(t, "email", info.FieldHash)
}

func TestCollectionService_CreateCollection_AlreadyExists(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	require.NoError(t, err)

	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	assert.IsType(t, &CollectionAlreadyExistsError{}, err)
}

func TestCollectionService_CreateCollection_EmptyName(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name: "", Database: "mydb",
	})
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

func TestCollectionService_CreateCollection_EmptyDatabase(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name: "users", Database: "",
	})
	assert.IsType(t, &CollectionEmptyDatabaseError{}, err)
}

func TestCollectionService_CreateCollection_InvalidStrategy(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name: "users", Database: "mydb", IDStrategy: "random",
	})
	assert.IsType(t, &CollectionInvalidIDStrategyError{}, err)
}

func TestCollectionService_CreateCollection_FieldHashMissingField(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.CreateCollection(context.Background(), &CreateCollectionRequest{
		Name: "users", Database: "mydb", IDStrategy: IDStrategyFieldHash,
	})
	assert.IsType(t, &CollectionMissingFieldHashError{}, err)
}

// ---------------------------------------------------------------------------
// DropCollection tests
// ---------------------------------------------------------------------------

func TestCollectionService_DropCollection(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	require.NoError(t, err)

	// Insert a document first.
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Alice"},
	})
	require.NoError(t, err)

	err = svc.DropCollection(ctx, &DropCollectionRequest{
		Name: "users", Database: "mydb",
	})
	require.NoError(t, err)

	// Verify collection is gone.
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	assert.IsType(t, &CollectionNotFoundError{}, err)
}

func TestCollectionService_DropCollection_NotFound(t *testing.T) {
	svc := newTestCollectionService()
	err := svc.DropCollection(context.Background(), &DropCollectionRequest{
		Name: "nope", Database: "mydb",
	})
	assert.IsType(t, &CollectionNotFoundError{}, err)
}

func TestCollectionService_DropCollection_EmptyName(t *testing.T) {
	svc := newTestCollectionService()
	err := svc.DropCollection(context.Background(), &DropCollectionRequest{
		Name: "", Database: "mydb",
	})
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

func TestCollectionService_DropCollection_EmptyDatabase(t *testing.T) {
	svc := newTestCollectionService()
	err := svc.DropCollection(context.Background(), &DropCollectionRequest{
		Name: "users", Database: "",
	})
	assert.IsType(t, &CollectionEmptyDatabaseError{}, err)
}

// ---------------------------------------------------------------------------
// ListCollections tests
// ---------------------------------------------------------------------------

func TestCollectionService_ListCollections(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "orders", Database: "mydb",
	})

	resp, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "mydb"})
	require.NoError(t, err)
	assert.Len(t, resp.Collections, 2)
}

func TestCollectionService_ListCollections_Empty(t *testing.T) {
	svc := newTestCollectionService()
	resp, err := svc.ListCollections(context.Background(), &ListCollectionsRequest{
		Database: "emptydb",
	})
	require.NoError(t, err)
	assert.Empty(t, resp.Collections)
}

func TestCollectionService_ListCollections_EmptyDatabase(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.ListCollections(context.Background(), &ListCollectionsRequest{
		Database: "",
	})
	assert.IsType(t, &CollectionEmptyDatabaseError{}, err)
}

func TestCollectionService_ListCollections_IsolatedByDatabase(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "db1",
	})
	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "db2",
	})

	resp1, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "db1"})
	require.NoError(t, err)
	assert.Len(t, resp1.Collections, 1)

	resp2, err := svc.ListCollections(ctx, &ListCollectionsRequest{Database: "db2"})
	require.NoError(t, err)
	assert.Len(t, resp2.Collections, 1)
}

// ---------------------------------------------------------------------------
// GetCollectionInfo tests
// ---------------------------------------------------------------------------

func TestCollectionService_GetCollectionInfo(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Equal(t, "users", info.Name)
	assert.Equal(t, "mydb", info.Database)
	assert.Equal(t, int64(0), info.DocumentCount)
}

func TestCollectionService_GetCollectionInfo_NotFound(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.GetCollectionInfo(context.Background(), "mydb", "nope")
	assert.IsType(t, &CollectionNotFoundError{}, err)
}

func TestCollectionService_GetCollectionInfo_EmptyName(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.GetCollectionInfo(context.Background(), "mydb", "")
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

func TestCollectionService_GetCollectionInfo_EmptyDatabase(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.GetCollectionInfo(context.Background(), "", "users")
	assert.IsType(t, &CollectionEmptyDatabaseError{}, err)
}

// ---------------------------------------------------------------------------
// InsertDocument tests
// ---------------------------------------------------------------------------

func TestCollectionService_InsertDocument(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users",
		Database:   "mydb",
		Document:   map[string]interface{}{"name": "Alice", "email": "alice@example.com"},
	})
	require.NoError(t, err)
	assert.NotZero(t, resp.ID)
}

func TestCollectionService_InsertDocument_FieldHash(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
		IDStrategy: IDStrategyFieldHash, FieldHash: "email",
	})

	resp1, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"email": "alice@example.com"},
	})
	require.NoError(t, err)

	// Same email should produce same ID (deterministic).
	resp2, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"email": "alice@example.com"},
	})
	require.NoError(t, err)
	assert.Equal(t, resp1.ID, resp2.ID)
}

func TestCollectionService_InsertDocument_Increment(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "orders", Database: "mydb",
		IDStrategy: IDStrategyIncrement,
	})

	resp1, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "orders", Database: "mydb",
		Document: map[string]interface{}{"item": "widget"},
	})
	require.NoError(t, err)

	resp2, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "orders", Database: "mydb",
		Document: map[string]interface{}{"item": "gadget"},
	})
	require.NoError(t, err)

	// Sequential IDs.
	assert.Equal(t, resp1.ID+1, resp2.ID)
}

func TestCollectionService_InsertDocument_EmptyDocument(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	_, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: nil,
	})
	assert.IsType(t, &CollectionEmptyDocumentError{}, err)
}

func TestCollectionService_InsertDocument_CollectionNotFound(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{
		Collection: "nope", Database: "mydb",
		Document: map[string]interface{}{"x": "y"},
	})
	assert.IsType(t, &CollectionNotFoundError{}, err)
}

func TestCollectionService_InsertDocument_EmptyName(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.InsertDocument(context.Background(), &InsertDocumentRequest{
		Collection: "", Database: "mydb",
		Document: map[string]interface{}{"x": "y"},
	})
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

// ---------------------------------------------------------------------------
// GetDocument tests
// ---------------------------------------------------------------------------

func TestCollectionService_GetDocument(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	insertResp, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Bob"},
	})

	getResp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "users", Database: "mydb", ID: insertResp.ID,
	})
	require.NoError(t, err)
	assert.Equal(t, insertResp.ID, getResp.ID)
	assert.Equal(t, "Bob", getResp.Document["name"])
}

func TestCollectionService_GetDocument_NotFound(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	_, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "users", Database: "mydb", ID: 999,
	})
	assert.IsType(t, &CollectionDocumentNotFoundError{}, err)
}

func TestCollectionService_GetDocument_ZeroID(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.GetDocument(context.Background(), &GetDocumentRequest{
		Collection: "users", Database: "mydb", ID: 0,
	})
	assert.IsType(t, &CollectionInvalidDocumentIDError{}, err)
}

func TestCollectionService_GetDocument_EmptyCollection(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.GetDocument(context.Background(), &GetDocumentRequest{
		Collection: "", Database: "mydb", ID: 1,
	})
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

// ---------------------------------------------------------------------------
// UpdateDocument tests
// ---------------------------------------------------------------------------

func TestCollectionService_UpdateDocument(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	insertResp, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Alice"},
	})

	updateResp, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "users", Database: "mydb", ID: insertResp.ID,
		Document: map[string]interface{}{"name": "Alice Updated", "age": float64(30)},
	})
	require.NoError(t, err)
	assert.Equal(t, insertResp.ID, updateResp.ID)

	// Verify updated content.
	getResp, _ := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "users", Database: "mydb", ID: insertResp.ID,
	})
	assert.Equal(t, "Alice Updated", getResp.Document["name"])
	assert.Equal(t, float64(30), getResp.Document["age"])
}

func TestCollectionService_UpdateDocument_NotFound(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	_, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "users", Database: "mydb", ID: 999,
		Document: map[string]interface{}{"x": "y"},
	})
	assert.IsType(t, &CollectionDocumentNotFoundError{}, err)
}

func TestCollectionService_UpdateDocument_ZeroID(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.UpdateDocument(context.Background(), &UpdateDocumentRequest{
		Collection: "users", Database: "mydb", ID: 0,
		Document: map[string]interface{}{"x": "y"},
	})
	assert.IsType(t, &CollectionInvalidDocumentIDError{}, err)
}

func TestCollectionService_UpdateDocument_EmptyDocument(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.UpdateDocument(context.Background(), &UpdateDocumentRequest{
		Collection: "users", Database: "mydb", ID: 1,
		Document: nil,
	})
	assert.IsType(t, &CollectionEmptyDocumentError{}, err)
}

// ---------------------------------------------------------------------------
// DeleteDocument tests
// ---------------------------------------------------------------------------

func TestCollectionService_DeleteDocument(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	insertResp, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Charlie"},
	})

	delResp, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "users", Database: "mydb", ID: insertResp.ID,
	})
	require.NoError(t, err)
	assert.True(t, delResp.Deleted)

	// Verify document is gone.
	_, err = svc.GetDocument(ctx, &GetDocumentRequest{
		Collection: "users", Database: "mydb", ID: insertResp.ID,
	})
	assert.IsType(t, &CollectionDocumentNotFoundError{}, err)
}

func TestCollectionService_DeleteDocument_NotFound(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	_, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "users", Database: "mydb", ID: 999,
	})
	assert.IsType(t, &CollectionDocumentNotFoundError{}, err)
}

func TestCollectionService_DeleteDocument_ZeroID(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.DeleteDocument(context.Background(), &DeleteDocumentRequest{
		Collection: "users", Database: "mydb", ID: 0,
	})
	assert.IsType(t, &CollectionInvalidDocumentIDError{}, err)
}

// ---------------------------------------------------------------------------
// ListDocuments tests
// ---------------------------------------------------------------------------

func TestCollectionService_ListDocuments(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "items", Database: "mydb", IDStrategy: IDStrategyIncrement,
	})

	for i := 0; i < 5; i++ {
		_, _ = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "items", Database: "mydb",
			Document: map[string]interface{}{"idx": float64(i)},
		})
	}

	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "items", Database: "mydb", PageSize: 3,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Documents, 3)
	assert.Equal(t, int64(5), resp.TotalCount)
	assert.NotEmpty(t, resp.NextPageToken)
}

func TestCollectionService_ListDocuments_Pagination(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "items", Database: "mydb", IDStrategy: IDStrategyIncrement,
	})

	for i := 0; i < 5; i++ {
		_, _ = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "items", Database: "mydb",
			Document: map[string]interface{}{"idx": float64(i)},
		})
	}

	// First page.
	resp1, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "items", Database: "mydb", PageSize: 3,
	})
	require.NoError(t, err)
	assert.Len(t, resp1.Documents, 3)

	// Second page.
	resp2, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "items", Database: "mydb",
		PageSize: 3, PageToken: resp1.NextPageToken,
	})
	require.NoError(t, err)
	assert.Len(t, resp2.Documents, 2)
	assert.Empty(t, resp2.NextPageToken)
}

func TestCollectionService_ListDocuments_Empty(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "empty", Database: "mydb",
	})

	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "empty", Database: "mydb",
	})
	require.NoError(t, err)
	assert.Empty(t, resp.Documents)
	assert.Equal(t, int64(0), resp.TotalCount)
}

func TestCollectionService_ListDocuments_InvalidPageToken(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "items", Database: "mydb",
	})

	_, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection: "items", Database: "mydb", PageToken: "notanumber",
	})
	assert.IsType(t, &InvalidPageTokenError{}, err)
}

func TestCollectionService_ListDocuments_EmptyCollection(t *testing.T) {
	svc := newTestCollectionService()
	_, err := svc.ListDocuments(context.Background(), &ListDocumentsRequest{
		Collection: "", Database: "mydb",
	})
	assert.IsType(t, &CollectionEmptyNameError{}, err)
}

// ---------------------------------------------------------------------------
// Multi-tenancy isolation tests
// ---------------------------------------------------------------------------

func TestCollectionService_MultiDatabase_Isolation(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	// Create same-named collection in two databases.
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "tenant1",
	})
	require.NoError(t, err)

	_, err = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "tenant2",
	})
	require.NoError(t, err)

	// Insert into tenant1.
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "tenant1",
		Document: map[string]interface{}{"name": "T1-User"},
	})
	require.NoError(t, err)

	// Insert into tenant2.
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "tenant2",
		Document: map[string]interface{}{"name": "T2-User"},
	})
	require.NoError(t, err)

	// Verify isolation.
	info1, _ := svc.GetCollectionInfo(ctx, "tenant1", "users")
	assert.Equal(t, int64(1), info1.DocumentCount)

	info2, _ := svc.GetCollectionInfo(ctx, "tenant2", "users")
	assert.Equal(t, int64(1), info2.DocumentCount)
}

// ---------------------------------------------------------------------------
// Schema auto-discovery tests
// ---------------------------------------------------------------------------

func TestCollectionService_SchemaDiscovery(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	_, _ = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{
			"name":   "Alice",
			"age":    float64(30),
			"active": true,
		},
	})

	info, err := svc.GetCollectionInfo(ctx, "mydb", "users")
	require.NoError(t, err)
	assert.Equal(t, "VARCHAR", info.Schema["name"])
	assert.Equal(t, "DOUBLE", info.Schema["age"])
	assert.Equal(t, "BOOLEAN", info.Schema["active"])
}

func TestCollectionService_SchemaDiscovery_JSON(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "docs", Database: "mydb",
	})

	_, _ = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "docs", Database: "mydb",
		Document: map[string]interface{}{
			"nested": map[string]interface{}{"a": "b"},
			"list":   []interface{}{1, 2, 3},
		},
	})

	info, err := svc.GetCollectionInfo(ctx, "mydb", "docs")
	require.NoError(t, err)
	assert.Equal(t, "JSON", info.Schema["nested"])
	assert.Equal(t, "JSON", info.Schema["list"])
}

// ---------------------------------------------------------------------------
// Validation helper tests
// ---------------------------------------------------------------------------

func TestValidateCollectionRequest(t *testing.T) {
	assert.IsType(t, &CollectionEmptyDatabaseError{}, validateCollectionRequest("", "name"))
	assert.IsType(t, &CollectionEmptyNameError{}, validateCollectionRequest("db", ""))
	assert.NoError(t, validateCollectionRequest("db", "name"))
}

func TestValidateIDStrategy(t *testing.T) {
	assert.NoError(t, validateIDStrategy(IDStrategyUnixNano, ""))
	assert.NoError(t, validateIDStrategy(IDStrategyIncrement, ""))
	assert.NoError(t, validateIDStrategy(IDStrategyFieldHash, "email"))
	assert.IsType(t, &CollectionMissingFieldHashError{}, validateIDStrategy(IDStrategyFieldHash, ""))
	assert.IsType(t, &CollectionInvalidIDStrategyError{}, validateIDStrategy("bad", ""))
}

func TestInferSQLType(t *testing.T) {
	assert.Equal(t, "VARCHAR", inferSQLType("hello"))
	assert.Equal(t, "DOUBLE", inferSQLType(float64(1.0)))
	assert.Equal(t, "BOOLEAN", inferSQLType(true))
	assert.Equal(t, "JSON", inferSQLType(map[string]interface{}{}))
	assert.Equal(t, "JSON", inferSQLType([]interface{}{}))
	assert.Equal(t, "VARCHAR", inferSQLType(42)) // int falls through to default
}

// ---------------------------------------------------------------------------
// WriteMode dispatch tests
// ---------------------------------------------------------------------------

func TestCollectionService_InsertDocument_WithWriteMode(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})

	resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users",
		Database:   "mydb",
		Document:   map[string]interface{}{"name": "Dave"},
		WriteMode:  writemode.Mode(1),
	})
	require.NoError(t, err)
	assert.NotZero(t, resp.ID)
}

func TestCollectionService_UpdateDocument_WithWriteMode(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	ins, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Eve"},
	})

	upd, err := svc.UpdateDocument(ctx, &UpdateDocumentRequest{
		Collection: "users", Database: "mydb", ID: ins.ID,
		Document:  map[string]interface{}{"name": "Eve Updated"},
		WriteMode: writemode.Mode(1),
	})
	require.NoError(t, err)
	assert.Equal(t, ins.ID, upd.ID)
}

func TestCollectionService_DeleteDocument_WithWriteMode(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	ins, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Frank"},
	})

	del, err := svc.DeleteDocument(ctx, &DeleteDocumentRequest{
		Collection: "users", Database: "mydb", ID: ins.ID,
		WriteMode: writemode.Mode(1),
	})
	require.NoError(t, err)
	assert.True(t, del.Deleted)
}

// ---------------------------------------------------------------------------
// Consistency dispatch tests
// ---------------------------------------------------------------------------

func TestCollectionService_GetDocument_WithConsistency(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "users", Database: "mydb",
	})
	ins, _ := svc.InsertDocument(ctx, &InsertDocumentRequest{
		Collection: "users", Database: "mydb",
		Document: map[string]interface{}{"name": "Grace"},
	})

	resp, err := svc.GetDocument(ctx, &GetDocumentRequest{
		Collection:  "users",
		Database:    "mydb",
		ID:          ins.ID,
		Consistency: consistency.Strong,
	})
	require.NoError(t, err)
	assert.Equal(t, "Grace", resp.Document["name"])
}

func TestCollectionService_ListDocuments_WithConsistency(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, _ = svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "items", Database: "mydb", IDStrategy: IDStrategyIncrement,
	})
	for i := 0; i < 3; i++ {
		_, _ = svc.InsertDocument(ctx, &InsertDocumentRequest{
			Collection: "items", Database: "mydb",
			Document: map[string]interface{}{"n": float64(i)},
		})
	}

	resp, err := svc.ListDocuments(ctx, &ListDocumentsRequest{
		Collection:  "items",
		Database:    "mydb",
		Consistency: consistency.Eventual,
	})
	require.NoError(t, err)
	assert.Len(t, resp.Documents, 3)
}

// ---------------------------------------------------------------------------
// NewCollectionServiceWithIndex tests
// ---------------------------------------------------------------------------

func TestNewCollectionServiceWithIndex(t *testing.T) {
	svc, _ := newTestCollectionServiceWithIndex()
	assert.NotNil(t, svc)
	assert.NotNil(t, svc.indexSvc)
}

func TestCollectionService_CreateCollection_WithIndexes(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes: []IndexDefinition{
			{FieldName: "email", Unique: true},
			{FieldName: "age", Sparse: true},
		},
	})
	require.NoError(t, err)
	assert.Len(t, info.Indexes, 2)

	// Verify indexes were registered with the index service.
	idxSvc.mu.Lock()
	defer idxSvc.mu.Unlock()
	emailIdx, ok := idxSvc.indexes["mydb.users.email"]
	require.True(t, ok)
	assert.True(t, emailIdx.Unique)

	ageIdx, ok := idxSvc.indexes["mydb.users.age"]
	require.True(t, ok)
	assert.True(t, ageIdx.Sparse)

	// A collection index definition has no case-sensitivity field, so both
	// must be created case-SENSITIVE, which is the behaviour they have always
	// had. Asserted because index.IndexConfig names the field for the DEFAULT:
	// its zero value folds case, and the engine honours the config now instead
	// of hardcoding CaseSensitive:true (go-qrdb#34). Leaving the field off this
	// literal would turn every collection index case-insensitive silently.
	assert.True(t, emailIdx.CaseSensitive,
		"collection index created case-INSENSITIVE")
	assert.True(t, ageIdx.CaseSensitive,
		"collection index created case-INSENSITIVE")
}

// TestCollectionService_CreateCollection_WithIndexes_NoIndexSvc pins the
// refusal of index definitions on a service with no index service. They used
// to be recorded in the metadata and silently not built, so the collection
// declared indexes -- and unique constraints -- that did not exist
// (go-qrdb#415: a create never exposes a collection whose indexes are not
// built).
func TestCollectionService_CreateCollection_WithIndexes_NoIndexSvc(t *testing.T) {
	svc := newTestCollectionService()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: "email", Unique: true}},
	})
	var invalid *CollectionInvalidIndexError
	require.ErrorAs(t, err, &invalid)

	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound, "a refused create must store nothing")
}

// TestCollectionService_CreateCollection_IndexWithoutField refuses a
// definition that names no field before anything is stored.
func TestCollectionService_CreateCollection_IndexWithoutField(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "users",
		Database: "mydb",
		Indexes:  []IndexDefinition{{FieldName: ""}},
	})
	var invalid *CollectionInvalidIndexError
	require.ErrorAs(t, err, &invalid)
	assert.Empty(t, idxSvc.names())
	_, err = svc.GetCollectionInfo(ctx, "mydb", "users")
	require.Error(t, err)
}

func TestCollectionService_CreateCollection_NoIndexes(t *testing.T) {
	svc, idxSvc := newTestCollectionServiceWithIndex()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name: "empty", Database: "mydb",
	})
	require.NoError(t, err)

	// No indexes should have been registered.
	idxSvc.mu.Lock()
	defer idxSvc.mu.Unlock()
	assert.Empty(t, idxSvc.indexes)
}

// ---------------------------------------------------------------------------
// Interface compliance
// ---------------------------------------------------------------------------

var _ CollectionServicer = (*CollectionService)(nil)

// ---------------------------------------------------------------------------
// Quota enforcement tests
// ---------------------------------------------------------------------------

// mockCollectionQuotaChecker is a test double for quota.Checker.
type mockCollectionQuotaChecker struct {
	checkFn func(ctx context.Context, tenantID string, resource quota.Resource) error
}

func (m *mockCollectionQuotaChecker) Check(ctx context.Context, tenantID string, resource quota.Resource) error {
	if m.checkFn != nil {
		return m.checkFn(ctx, tenantID, resource)
	}
	return nil
}

func (m *mockCollectionQuotaChecker) CheckN(ctx context.Context, tenantID string, resource quota.Resource, n int64) error {
	return nil
}

func (m *mockCollectionQuotaChecker) Usage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error) {
	return 0, nil
}

func TestCollectionService_CreateCollection_QuotaExceeded(t *testing.T) {
	exceeded := &quota.ExceededError{
		TenantID: "acme",
		Resource: quota.ResourceCollections,
		Current:  10,
		Limit:    10,
	}
	checker := &mockCollectionQuotaChecker{
		checkFn: func(_ context.Context, _ string, _ quota.Resource) error {
			return exceeded
		},
	}

	svc := newTestCollectionService().WithCollectionQuotaChecker(checker)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "blocked",
		Database: "mydb",
	})
	if err == nil {
		t.Fatal("CreateCollection() returned nil, want *quota.ExceededError")
	}
	var qErr *quota.ExceededError
	if !errors.As(err, &qErr) {
		t.Fatalf("CreateCollection() error type = %T, want *quota.ExceededError", err)
	}
	if qErr.Resource != quota.ResourceCollections {
		t.Errorf("ExceededError.Resource = %v, want ResourceCollections", qErr.Resource)
	}
}

func TestCollectionService_CreateCollection_NoQuotaChecker(t *testing.T) {
	// Without a quota checker, creation must succeed normally.
	svc := newTestCollectionService()
	ctx := context.Background()

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "noquota",
		Database: "mydb",
	})
	require.NoError(t, err)
	assert.Equal(t, "noquota", info.Name)
}

func TestCollectionService_CreateCollection_QuotaPasses(t *testing.T) {
	var checkedTenantID string
	var checkedResource quota.Resource
	checker := &mockCollectionQuotaChecker{
		checkFn: func(_ context.Context, tenantID string, resource quota.Resource) error {
			checkedTenantID = tenantID
			checkedResource = resource
			return nil // quota allows creation
		},
	}

	svc := newTestCollectionService().WithCollectionQuotaChecker(checker)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	info, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Name:     "allowed",
		Database: "mydb",
	})
	require.NoError(t, err)
	assert.Equal(t, "allowed", info.Name)
	if checkedTenantID != "acme" {
		t.Errorf("quota.Check() tenantID = %q, want %q", checkedTenantID, "acme")
	}
	if checkedResource != quota.ResourceCollections {
		t.Errorf("quota.Check() resource = %v, want ResourceCollections", checkedResource)
	}
}

// TestCollectionService_CreateCollection_TenantWithoutRecord: the checker has
// a record for no tenant. The system tenant, which never has one, creates; any
// other tenant is refused and nothing is written.
func TestCollectionService_CreateCollection_TenantWithoutRecord(t *testing.T) {
	checker := &mockCollectionQuotaChecker{
		checkFn: func(context.Context, string, quota.Resource) error { return tenant.ErrTenantNotFound },
	}
	req := &CreateCollectionRequest{Name: "docs", Database: "mydb"}
	for name, ctx := range map[string]context.Context{
		"no tenant bound":     context.Background(),
		"system tenant bound": tenant.WithTenantID(context.Background(), tenantid.System),
	} {
		t.Run(name, func(t *testing.T) {
			info, err := newTestCollectionService().WithCollectionQuotaChecker(checker).CreateCollection(ctx, req)
			require.NoError(t, err)
			assert.Equal(t, "docs", info.Name)
		})
	}
	t.Run("unknown tenant", func(t *testing.T) {
		svc := newTestCollectionService().WithCollectionQuotaChecker(checker)
		ctx := tenant.WithTenantID(context.Background(), "ghost")
		_, err := svc.CreateCollection(ctx, req)
		require.ErrorIs(t, err, tenant.ErrTenantNotFound)
		_, err = svc.GetCollectionInfo(ctx, "mydb", "docs")
		require.Error(t, err, "the refused collection exists")
	})
}

// slotRecorder is a QuotaUsageRecorder holding one tenant's collection usage
// to a limit.
type slotRecorder struct{ used, limit int64 }

func (r *slotRecorder) IncrementQuotaUsage(_ context.Context, tenantID string, _ quota.Resource, n int64) (*tenant.TenantInfo, error) {
	if r.used+n > r.limit {
		return nil, &tenant.QuotaExceededError{TenantID: tenantID, Current: r.used, Delta: n, Limit: r.limit}
	}
	r.used += n
	return nil, nil
}

func (r *slotRecorder) DecrementQuotaUsage(_ context.Context, _ string, _ quota.Resource, n int64) (*tenant.TenantInfo, error) {
	r.used -= n
	return nil, nil
}

type failingWorkJournal struct{}

func (failingWorkJournal) Record(context.Context, string, string) error {
	return errors.New("journal refused")
}

// A create that reserved its slot and did not leave a collection gives the
// slot back, wherever it stopped.
func TestCollectionService_CreateCollection_AbandonedCreateReleasesItsSlot(t *testing.T) {
	indexed := []IndexDefinition{{FieldName: "email"}}
	tests := map[string]struct {
		svc     *CollectionService
		indexes []IndexDefinition
	}{
		"journal":  {svc: newTestCollectionService().WithWorkJournal(failingWorkJournal{})},
		"metadata": {svc: NewCollectionService(newPutAlwaysFailKV())},
		"index": {
			svc:     NewCollectionServiceWithIndex(newResolvedKVSvc(), &failingIndexSvc{createErr: errors.New("index refused")}),
			indexes: indexed,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			slots := &slotRecorder{used: 1, limit: 2}
			svc := tc.svc.WithCollectionQuotaUsage(slots, nil)
			ctx := tenant.WithTenantID(context.Background(), "acme")
			_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "mydb", Indexes: tc.indexes})
			if err == nil {
				t.Fatal("the create passed")
			}
			if slots.used != 1 {
				t.Fatalf("usage = %d after the abandoned create, want 1", slots.used)
			}
		})
	}
}

// The reservation itself refuses the create that lost the last slot to a
// concurrent one, and nothing is written.
func TestCollectionService_CreateCollection_LostReservationIsRefused(t *testing.T) {
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv).WithCollectionQuotaUsage(&slotRecorder{used: 2, limit: 2}, nil)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Name: "c", Database: "mydb"})
	exceeded, ok := errors.AsType[*quota.ExceededError](err)
	if !ok || exceeded.Resource != quota.ResourceCollections || exceeded.TenantID != "acme" || exceeded.Limit != 2 {
		t.Fatalf("err = %v, want a *quota.ExceededError for acme's collections", err)
	}
	if _, err := svc.GetCollectionInfo(ctx, "mydb", "c"); err == nil {
		t.Fatal("the refused collection exists")
	}
}

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This file covers collection teardown of the replicated ID sequence
// (go-qrdb#411). CollectionService and SequenceService are backed by
// separate stores here because they consume different interfaces --
// kvService and sequenceKVService/TransactionServicer -- and they address
// disjoint keyspaces in production too (__sys:collections/ versus __seq:),
// so the split loses nothing the tests need.

// newIncrementCollectionService returns a CollectionService wired exactly
// the way production wires it for IDStrategyIncrement (see
// pkg/server/tenant_host.go and pkg/server/lifecycle), together with the
// document store and the sequence store so a test can inspect both.
func newIncrementCollectionService() (*CollectionService, *memoryKVSvc, *fakeCatalogStore) {
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	svc := NewCollectionService(kv).WithSequenceService(NewSequenceService(seqStore, seqStore))
	return svc, kv, seqStore
}

// createIncrementCollection creates an IDStrategyIncrement collection and
// inserts n auto-ID documents into it, returning the IDs it was handed.
func createIncrementCollection(t *testing.T, svc *CollectionService, database, name string, n int) []uint64 {
	t.Helper()
	ctx := context.Background()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{
		Database:   database,
		Name:       name,
		IDStrategy: IDStrategyIncrement,
	})
	require.NoError(t, err)

	ids := make([]uint64, 0, n)
	for i := 0; i < n; i++ {
		resp, err := svc.InsertDocument(ctx, &InsertDocumentRequest{
			Database:   database,
			Collection: name,
			Document:   map[string]interface{}{"n": i},
		})
		require.NoError(t, err)
		ids = append(ids, resp.ID)
	}
	return ids
}

// TestCollectionService_DropCollection_ReclaimsTheIncrementSequence is the
// failing-first test for go-qrdb#411: before the fix the counter key
// survived the drop, and nothing in the system would ever name it again.
func TestCollectionService_DropCollection_ReclaimsTheIncrementSequence(t *testing.T) {
	ctx := context.Background()
	svc, _, seqStore := newIncrementCollectionService()

	createIncrementCollection(t, svc, "mydb", "users", 3)
	seqKey := tableSequenceKey("mydb", seqNameForTest(t, svc, "mydb", "users"))
	_, err := seqStore.Get(ctx, seqKey)
	require.NoError(t, err, "inserting with IDStrategyIncrement must have created the counter key")

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	_, err = seqStore.Get(ctx, seqKey)
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound, "dropping a collection must reclaim its replicated ID sequence, not leave a key per dropped collection behind forever")
}

// TestCollectionService_DropCollection_RecreatedNameRestartsIDsAtOne is the
// name-reuse question, answered by measurement.
//
// BEFORE the fix this collection's first document was ID 4: the counter
// survived the drop and the recreated collection inherited its high-water
// mark, so `increment` delivered neither of the two properties
// docs/collections/architecture.md promises it ("dense, small, predictable
// IDs"). It RESUMED -- it did not reset -- so no ID was ever reissued and
// this was never a collision defect, only a broken promise plus the leak.
func TestCollectionService_DropCollection_RecreatedNameRestartsIDsAtOne(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := newIncrementCollectionService()

	first := createIncrementCollection(t, svc, "mydb", "users", 3)
	require.Equal(t, []uint64{1, 2, 3}, first)

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	second := createIncrementCollection(t, svc, "mydb", "users", 3)
	assert.Equal(t, []uint64{1, 2, 3}, second, "a collection recreated under a dropped name must not inherit the dropped collection's counter")
}

// TestCollectionService_DropCollection_IncrementAgreesAcrossBothWirings
// pins the divergence the leak produced. IDStrategyIncrement has two
// implementations -- the replicated SequenceServicer (production) and the
// process-local fallback -- and before the fix they disagreed about what a
// recreated name does: the fallback restarted at 1 because DropCollection
// drops its cache entry, while the replicated path resumed. The only
// wiring that matched the documented behaviour was the one that cannot
// deliver unique IDs across a restart or across replicas.
func TestCollectionService_DropCollection_IncrementAgreesAcrossBothWirings(t *testing.T) {
	ctx := context.Background()

	replicated, _, _ := newIncrementCollectionService()
	createIncrementCollection(t, replicated, "mydb", "users", 3)
	require.NoError(t, replicated.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	replicatedIDs := createIncrementCollection(t, replicated, "mydb", "users", 2)

	fallback := NewCollectionService(newResolvedKVSvc())
	createIncrementCollection(t, fallback, "mydb", "users", 3)
	require.NoError(t, fallback.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	fallbackIDs := createIncrementCollection(t, fallback, "mydb", "users", 2)

	assert.Equal(t, fallbackIDs, replicatedIDs, "the replicated and process-local implementations of IDStrategyIncrement must agree on what a recreated collection does")
}

// TestCollectionService_DropCollection_DocumentsGoBeforeTheSequence is the
// ordering that matters most: a counter restarted while documents still
// exist would reissue an ID a live document already holds and silently
// overwrite it. The recording servicer asserts the collection is already
// empty at the moment its sequence is deleted.
func TestCollectionService_DropCollection_DocumentsGoBeforeTheSequence(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()

	var docPrefix string
	rec := &recordingSequenceService{
		SequenceServicer: NewSequenceService(seqStore, seqStore),
		onDelete: func() {
			keys, err := kv.List(ctx, docPrefix)
			require.NoError(t, err)
			assert.Empty(t, keys, "every document must be deleted before the sequence is, or a restarted counter can collide with a live document")
		},
	}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 4)
	docPrefix = docPrefixForTest(t, svc, "mydb", "users")
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	assert.Equal(t, 1, rec.deletes())
}

// TestCollectionService_DropCollection_SequenceGoesBeforeTheMetadata is the
// other half of the ordering: the metadata is what makes the collection
// resolvable, so deleting it first would strand the counter where no
// re-issued drop could reach it (the retry would fail with
// CollectionNotFoundError before getting this far).
func TestCollectionService_DropCollection_SequenceGoesBeforeTheMetadata(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()

	rec := &recordingSequenceService{
		SequenceServicer: NewSequenceService(seqStore, seqStore),
		onDelete: func() {
			raw, err := kv.Get(ctx, collectionMetadataKey("mydb", "users"))
			require.NoError(t, err, "the metadata must outlive the sequence delete so an interrupted drop stays retryable")
			assert.NotEmpty(t, raw)
		},
	}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 1)
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	assert.Equal(t, 1, rec.deletes())
}

// TestCollectionService_DropCollection_SequenceDeleteFailureFailsTheDrop
// pins the choice not to skip past a sequence that cannot be reclaimed:
// reporting success over an unreclaimed counter is the defect itself, and
// the surviving metadata is what makes the retry possible.
func TestCollectionService_DropCollection_SequenceDeleteFailureFailsTheDrop(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	sentinel := errors.New("sequence store unavailable")

	rec := &recordingSequenceService{
		SequenceServicer: NewSequenceService(seqStore, seqStore),
		deleteErr:        sentinel,
	}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 2)

	err := svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "delete-sequence", metaErr.Op)
	require.ErrorIs(t, err, sentinel)

	raw, err := kv.Get(ctx, collectionMetadataKey("mydb", "users"))
	require.NoError(t, err, "a failed drop must leave the metadata so the operation is retryable")
	assert.NotEmpty(t, raw)
}

// TestCollectionService_DropCollection_RetryAfterSequenceFailureCompletes
// is the point of leaving the metadata behind: re-issuing the drop finishes
// it, which only works because deleting an already-absent sequence is
// success.
func TestCollectionService_DropCollection_RetryAfterSequenceFailureCompletes(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()

	rec := &recordingSequenceService{
		SequenceServicer: NewSequenceService(seqStore, seqStore),
		deleteErr:        errors.New("transient"),
		deleteErrOnce:    true,
	}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 2)
	seqName := seqNameForTest(t, svc, "mydb", "users")
	require.Error(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	_, err := kv.Get(ctx, collectionMetadataKey("mydb", "users"))
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound)

	_, err = seqStore.Get(ctx, tableSequenceKey("mydb", seqName))
	require.ErrorAs(t, err, &notFound)
}

// TestCollectionService_DropCollection_SiblingCollectionSequencesSurvive
// guards the sequence name's collection scoping: dropping one collection
// must not disturb another's counter, in the same database or another one.
func TestCollectionService_DropCollection_SiblingCollectionSequencesSurvive(t *testing.T) {
	ctx := context.Background()
	svc, _, seqStore := newIncrementCollectionService()
	seq := NewSequenceService(seqStore, seqStore)

	createIncrementCollection(t, svc, "mydb", "users", 3)
	createIncrementCollection(t, svc, "mydb", "orders", 5)
	createIncrementCollection(t, svc, "otherdb", "users", 7)

	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	orders, err := seq.Peek(ctx, "mydb", seqNameForTest(t, svc, "mydb", "orders"))
	require.NoError(t, err)
	assert.Equal(t, uint64(5), orders)

	otherUsers, err := seq.Peek(ctx, "otherdb", seqNameForTest(t, svc, "otherdb", "users"))
	require.NoError(t, err)
	assert.Equal(t, uint64(7), otherUsers)
}

// TestCollectionService_DropCollection_NonIncrementCollectionProposesNothing
// pins the cost of issuing the delete unconditionally rather than reading
// the strategy out of the metadata: a collection that never allocated a
// counter costs one read and proposes nothing.
func TestCollectionService_DropCollection_NonIncrementCollectionProposesNothing(t *testing.T) {
	ctx := context.Background()
	svc, _, seqStore := newIncrementCollectionService()

	_, err := svc.CreateCollection(ctx, &CreateCollectionRequest{Database: "mydb", Name: "events"})
	require.NoError(t, err)
	_, err = svc.InsertDocument(ctx, &InsertDocumentRequest{
		Database: "mydb", Collection: "events", Document: map[string]interface{}{"a": 1},
	})
	require.NoError(t, err)

	before := seqStore.executeCallsSnapshot()
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "events"}))
	assert.Equal(t, before, seqStore.executeCallsSnapshot())
}

// TestCollectionService_DropCollection_WithoutSequenceServiceIsUnchanged
// covers the nil-seqSvc branch: a service built without WithSequenceService
// drops exactly what it always did.
func TestCollectionService_DropCollection_WithoutSequenceServiceIsUnchanged(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	svc := NewCollectionService(kv)

	createIncrementCollection(t, svc, "mydb", "users", 2)
	require.NoError(t, svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"}))

	_, err := kv.Get(ctx, collectionMetadataKey("mydb", "users"))
	var notFound *KeyNotFoundError
	require.ErrorAs(t, err, &notFound)
}

// TestCollectionService_DropCollection_MissingCollectionNeverTouchesSequence
// keeps the not-found guard ahead of every reclamation step, so a typo can
// never reclaim a live collection's counter.
func TestCollectionService_DropCollection_MissingCollectionNeverTouchesSequence(t *testing.T) {
	ctx := context.Background()
	kv := newResolvedKVSvc()
	seqStore := newFakeCatalogStore()
	rec := &recordingSequenceService{SequenceServicer: NewSequenceService(seqStore, seqStore)}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	err := svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "absent"})
	var notFound *CollectionNotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Zero(t, rec.deletes())
}

// TestCollectionService_DropCollection_DocumentFailureLeavesTheSequence is
// the failure-boundary proof of the documents-before-sequence ordering: a
// drop that cannot reclaim every document must not have restarted the
// counter, or the retry would insert over a document that is still there.
func TestCollectionService_DropCollection_DocumentFailureLeavesTheSequence(t *testing.T) {
	ctx := context.Background()
	kv := &failingKVSvc{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	rec := &recordingSequenceService{SequenceServicer: NewSequenceService(seqStore, seqStore)}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 3)
	kv.deleteErr = errors.New("storage unavailable")

	err := svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "delete-document", metaErr.Op)
	assert.Zero(t, rec.deletes(), "the sequence must not be reclaimed while documents survive")

	current, err := NewSequenceService(seqStore, seqStore).Peek(ctx, "mydb", seqNameForTest(t, svc, "mydb", "users"))
	require.NoError(t, err)
	assert.Equal(t, uint64(3), current, "the counter must still be past every surviving document's ID")
}

// TestCollectionService_DropCollection_ListFailureIsTyped covers the
// enumeration step: a drop that cannot even list the documents reports that
// rather than proceeding to reclaim anything.
func TestCollectionService_DropCollection_ListFailureIsTyped(t *testing.T) {
	ctx := context.Background()
	kv := &failingKVSvc{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	rec := &recordingSequenceService{SequenceServicer: NewSequenceService(seqStore, seqStore)}
	svc := NewCollectionService(kv).WithSequenceService(rec)

	createIncrementCollection(t, svc, "mydb", "users", 1)
	kv.listErr = errors.New("storage unavailable")

	err := svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "list-documents", metaErr.Op)
	assert.Zero(t, rec.deletes())
}

// TestCollectionService_DropCollection_MetadataFailureIsTyped covers the
// last step. The sequence is already gone at this point, which is exactly
// the state the chosen ordering accepts: a live but EMPTY collection whose
// counter has restarted, with nothing left to collide with.
func TestCollectionService_DropCollection_MetadataFailureIsTyped(t *testing.T) {
	ctx := context.Background()
	kv := &failingKVSvc{memoryKVSvc: newResolvedKVSvc()}
	seqStore := newFakeCatalogStore()
	svc := NewCollectionService(kv).WithSequenceService(NewSequenceService(seqStore, seqStore))

	createIncrementCollection(t, svc, "mydb", "users", 0)
	kv.deleteErr = errors.New("storage unavailable")

	err := svc.DropCollection(ctx, &DropCollectionRequest{Database: "mydb", Name: "users"})
	var metaErr *CollectionMetadataError
	require.ErrorAs(t, err, &metaErr)
	assert.Equal(t, "delete-metadata", metaErr.Op)

	keys, err := kv.List(ctx, docPrefixForTest(t, svc, "mydb", "users"))
	require.NoError(t, err)
	assert.Empty(t, keys, "the collection the retry will finish dropping is empty, so a restarted counter collides with nothing")
}

// ---------------------------------------------------------------------------
// failingKVSvc
// ---------------------------------------------------------------------------

// failingKVSvc wraps memoryKVSvc, turning Delete and List into injectable
// failures so DropCollection's error branches can be reached. Every other
// method is promoted from the embedded store.
type failingKVSvc struct {
	*memoryKVSvc

	deleteErr error
	listErr   error
}

// Compile-time interface check, beside the type, so the double cannot
// silently stop satisfying the interface it stands in for.
var _ kvService = (*failingKVSvc)(nil)

func (f *failingKVSvc) Delete(ctx context.Context, key string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	return f.memoryKVSvc.Delete(ctx, key)
}

func (f *failingKVSvc) List(ctx context.Context, prefix string) ([]string, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.memoryKVSvc.List(ctx, prefix)
}

// Scan fails like List for a document prefix -- the teardown enumerates
// documents with it -- and passes through for the metadata scans the sweeper
// and ListCollections issue.
func (f *failingKVSvc) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	if f.listErr != nil && strings.HasPrefix(prefix, collectionDataPrefix) {
		return nil, f.listErr
	}
	return f.memoryKVSvc.Scan(ctx, prefix)
}

// CompareAndDelete fails like Delete: the teardown removes documents and the
// metadata with it.
func (f *failingKVSvc) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.deleteErr != nil {
		return false, f.deleteErr
	}
	return f.memoryKVSvc.CompareAndDelete(ctx, key, expected)
}

// ---------------------------------------------------------------------------
// recordingSequenceService
// ---------------------------------------------------------------------------

// recordingSequenceService wraps a real SequenceServicer, counting Delete
// calls, running a hook at the moment of each one so a test can observe the
// surrounding state, and optionally failing them.
type recordingSequenceService struct {
	SequenceServicer

	mu        sync.Mutex
	onDelete  func()
	deleteErr error
	// deleteErrOnce makes deleteErr fire on the first Delete only, so a
	// test can exercise the retry that follows a transient failure.
	deleteErrOnce bool
	deleteCalls   int
}

// Compile-time interface check, beside the type, so the double cannot
// silently stop satisfying the interface it stands in for.
var _ SequenceServicer = (*recordingSequenceService)(nil)

func (r *recordingSequenceService) Delete(ctx context.Context, database, name string) error {
	r.mu.Lock()
	r.deleteCalls++
	hook := r.onDelete
	err := r.deleteErr
	if err != nil && r.deleteErrOnce {
		r.deleteErr = nil
	}
	r.mu.Unlock()

	if hook != nil {
		hook()
	}
	if err != nil {
		return err
	}
	return r.SequenceServicer.Delete(ctx, database, name)
}

func (r *recordingSequenceService) deletes() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.deleteCalls
}
