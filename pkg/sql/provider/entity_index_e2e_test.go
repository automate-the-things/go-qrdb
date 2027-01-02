//go:build qrdb_sql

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

package provider_test

import (
	"context"
	"errors"
	"io"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	qrdbengine "github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/provider"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const indexE2EDatabase = "shop"

// indexedPerson has one index of each kind the SQL tables offer: a string, a
// number and a case-insensitive string.
type indexedPerson struct {
	ID    uint64 `json:"id"`
	Email string `json:"email" index:"true"`
	Age   int64  `json:"age" index:"true"`
	City  string `json:"city" index:"case_insensitive"`
}

func (p *indexedPerson) EntityID() uint64      { return p.ID }
func (p *indexedPerson) SetEntityID(id uint64) { p.ID = id }

// recordingIndex is the real index service, noting the names asked for and
// the keys returned.
type recordingIndex struct {
	service.IndexServicer
	names []string
	keys  []string
}

func (r *recordingIndex) Query(ctx context.Context, name string, value []byte) ([][]byte, error) {
	keys, err := r.IndexServicer.Query(ctx, name, value)
	r.record(name, keys)
	return keys, err
}

func (r *recordingIndex) Scan(ctx context.Context, name string, start, end []byte) (map[string][][]byte, error) {
	entries, err := r.IndexServicer.Scan(ctx, name, start, end)
	r.record(name, nil)
	for _, keys := range entries {
		r.record(name, keys)
	}
	return entries, err
}

func (r *recordingIndex) record(name string, keys [][]byte) {
	r.names = append(r.names, name)
	for _, k := range keys {
		r.keys = append(r.keys, string(k))
	}
}

// recordingKV is the real KV service, noting the keys read one by one and the
// number of scans.
type recordingKV struct {
	service.KVServicer
	gets  []string
	scans int
}

func (r *recordingKV) Get(ctx context.Context, key string) ([]byte, error) {
	r.gets = append(r.gets, key)
	return r.KVServicer.Get(ctx, key)
}

func (r *recordingKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	r.scans++
	return r.KVServicer.Scan(ctx, prefix)
}

// indexE2E is one node's KV and index services with the SQL provider over them.
type indexE2E struct {
	kv   *recordingKV
	idx  *recordingIndex
	prov *provider.Provider
}

// newIndexE2E wires a node as it boots, storage to engine to services, and
// saves the same people for two tenants through DAOs over namespaced stores.
// Without withIndex the node has no index service at all.
func newIndexE2E(t *testing.T, entityType string, withIndex bool, opts ...dao.Option) *indexE2E {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { require.NoError(t, stg.Close()) })
	host := backend.NewLocalBackend(qrdbengine.NewKVEngine(stg))

	h := &indexE2E{kv: &recordingKV{KVServicer: service.NewKVService(host, 0)}}
	var storeIndex service.IndexServicer
	var provOpts []func(*provider.Provider)
	if withIndex {
		h.idx = &recordingIndex{IndexServicer: service.NewIndexService(host, 0)}
		storeIndex = h.idx.IndexServicer
		provOpts = append(provOpts, provider.WithIndexService(h.idx))
	}
	h.prov = provider.NewProvider(indexE2EDatabase, h.kv, provOpts...)

	store, err := lifecycle.NewGuardedKVStoreAdapter(h.kv.KVServicer, storeIndex, service.NewTransactionService(host, 0))
	require.NoError(t, err)
	t.Cleanup(func() { entity.Global().Unregister(entityType) })
	for _, tenantID := range []string{"acme", "globex"} {
		scoped, err := kvstore.NewNamespacedKVStore(store, tenant.ComposeNamespace(tenantID, indexE2EDatabase))
		require.NoError(t, err)
		people, err := dao.New(scoped, entityType, func() *indexedPerson { return &indexedPerson{} }, opts...)
		require.NoError(t, err)
		for _, p := range []*indexedPerson{
			{ID: 1, Email: "ann@" + tenantID, Age: 9, City: "Oslo"},
			{ID: 2, Email: "bob@" + tenantID, Age: 30, City: "oslo"},
			{ID: 3, Email: "cat@" + tenantID, Age: 100, City: "Rome"},
		} {
			require.NoError(t, people.Save(t.Context(), p))
		}
	}
	return h
}

// emails runs query as a session of tenant acme and returns its one column.
func (h *indexE2E) emails(t *testing.T, query string) []string {
	t.Helper()
	eng := engine.New(engine.Config{Provider: h.prov})
	defer func() { require.NoError(t, eng.Close()) }()
	session := provider.NewSession(sqle.NewBaseSessionWithVariables(eng.Variables()), &auth.Identity{TenantID: "acme"})
	ctx := sqle.NewContext(t.Context(), sqle.WithSession(session))
	ctx.SetCurrentDatabase(indexE2EDatabase)

	_, iter, _, err := eng.Query(ctx, query)
	require.NoError(t, err)
	defer func() { require.NoError(t, iter.Close(ctx)) }()
	var out []string
	for {
		row, err := iter.Next(ctx)
		if errors.Is(err, io.EOF) {
			return out
		}
		require.NoError(t, err)
		require.Len(t, row, 1)
		email, ok := row[0].(string)
		require.True(t, ok, "email is %T", row[0])
		out = append(out, email)
	}
}

// TestEntityIndex_EndToEnd runs indexed queries through the SQL engine over
// the indexes a real DAO registered, with and without a DAO database.
func TestEntityIndex_EndToEnd(t *testing.T) {
	namespace := tenant.ComposeNamespace("acme", indexE2EDatabase)
	for _, scope := range []struct {
		name, entityType, indexPrefix string
		opts                          []dao.Option
	}{
		{"no database", "IndexedPerson", "IndexedPerson.", nil},
		{"database", "IndexedShopPerson", indexE2EDatabase + ".IndexedShopPerson.",
			[]dao.Option{dao.WithDatabase(indexE2EDatabase)}},
	} {
		t.Run(scope.name, func(t *testing.T) {
			h := newIndexE2E(t, scope.entityType, true, scope.opts...)
			for _, tc := range []struct {
				name, where, field string
				// ids are the rows the index returns, want those that match.
				ids, want []string
			}{
				{"string", "email = 'bob@acme'", "Email", []string{"2"}, []string{"bob@acme"}},
				// As text, "100" sorts below "20" and "9" above it.
				{"numeric range", "age BETWEEN 20 AND 200", "Age", []string{"2", "3"}, []string{"bob@acme", "cat@acme"}},
				// The index answers for both spellings; the filter above the
				// indexed read keeps the one asked for.
				{"case-insensitive", "city = 'Oslo'", "City", []string{"1", "2"}, []string{"ann@acme"}},
				{"other tenant's value", "email = 'bob@globex'", "Email", nil, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					h.idx.names, h.idx.keys = nil, nil
					h.kv.gets, h.kv.scans = nil, 0

					require.ElementsMatch(t, tc.want, h.emails(t, "SELECT email FROM "+scope.entityType+" WHERE "+tc.where))

					require.NotEmpty(t, h.idx.names, "the query must read the index")
					for _, name := range h.idx.names {
						require.Equal(t, namespace+scope.indexPrefix+tc.field, name)
					}
					var keys []string
					for _, id := range tc.ids {
						keys = append(keys, namespace+scope.entityType+"/"+id)
					}
					require.ElementsMatch(t, keys, h.idx.keys)
					require.ElementsMatch(t, keys, h.kv.gets, "a row is read by its index key as it is, not prefixed again")
					require.Zero(t, h.kv.scans, "the index answers, not a scan")
				})
			}
		})
	}
}

// TestEntityIndex_EndToEndWithoutSubsystem runs the same queries on a node
// that has no index service: the table is scanned and the rows are the same.
func TestEntityIndex_EndToEndWithoutSubsystem(t *testing.T) {
	const entityType = "UnindexedPerson"
	h := newIndexE2E(t, entityType, false)
	for where, want := range map[string][]string{
		"email = 'bob@acme'":       {"bob@acme"},
		"age BETWEEN 20 AND 200":   {"bob@acme", "cat@acme"},
		"city = 'Oslo'":            {"ann@acme"},
		"email = 'bob@globex'":     nil,
		"city = 'Rome' OR age = 9": {"ann@acme", "cat@acme"},
	} {
		h.kv.gets, h.kv.scans = nil, 0
		require.ElementsMatch(t, want, h.emails(t, "SELECT email FROM "+entityType+" WHERE "+where), where)
		require.Positive(t, h.kv.scans, where)
		require.Empty(t, h.kv.gets, where)
	}
}
