//go:build integration

// Copyright (c) 2025 Jeremy Hahn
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

package integration_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// tenantIndexes is what writeTenantIndexes created for one tenant database.
type tenantIndexes struct {
	tenantID string
	db       string
	marker   string
	// standalone is an index created through the index service.
	standalone string
	// collection is the collection whose indexed field gives it an index
	// owned by the collection.
	collection string
	// table carries a two-column (compound) index definition.
	table string
}

// writeTenantIndexes creates, through the tenant's per-(tenant, db) service
// registry, a standalone secondary index, a collection with an indexed field
// and a table with a two-column index, so the index catalog and the compound
// index definitions of the tenant database all hold a record of it.
func writeTenantIndexes(t *testing.T, n *qrdbnode.Node, tenantID, db string) tenantIndexes {
	t.Helper()
	marker := "idxres" + strings.ReplaceAll(tenantID, "-", "") + db
	d := tenantIndexes{
		tenantID:   tenantID,
		db:         db,
		marker:     marker,
		standalone: marker + "byname",
		collection: marker + "col",
		table:      marker + "tbl",
	}
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), tenantID), db)
	reg := n.Server().ServiceRegistry()

	idx, err := reg.IndexService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s IndexService: %v", tenantID, db, err)
	}
	if err := idx.CreateIndex(ctx, d.standalone, "name", index.IndexConfig{Name: d.standalone, CaseSensitive: true}); err != nil {
		t.Fatalf("%s/%s create index: %v", tenantID, db, err)
	}

	cols, err := reg.CollectionService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s CollectionService: %v", tenantID, db, err)
	}
	if _, err := cols.CreateCollection(ctx, &service.CreateCollectionRequest{
		Name: d.collection, Database: db,
		Indexes: []service.IndexDefinition{{FieldName: "email"}},
	}); err != nil {
		t.Fatalf("%s/%s create collection: %v", tenantID, db, err)
	}
	if _, err := cols.InsertDocument(ctx, &service.InsertDocumentRequest{
		Collection: d.collection, Database: db,
		Document: map[string]interface{}{"email": marker + "@example.test"},
	}); err != nil {
		t.Fatalf("%s/%s insert document: %v", tenantID, db, err)
	}

	tables, err := reg.TableService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s TableService: %v", tenantID, db, err)
	}
	if _, err := tables.CreateTable(ctx, &service.CreateTableRequest{
		Database: db,
		Name:     d.table,
		Columns: []service.ColumnDef{
			{Name: "id", Type: "BIGINT"},
			{Name: "a", Type: "BIGINT"},
			{Name: "b", Type: "BIGINT"},
		},
	}); err != nil {
		t.Fatalf("%s/%s create table: %v", tenantID, db, err)
	}
	if err := tables.CreateIndex(ctx, &service.CreateTableIndexRequest{
		Database: db,
		Table:    d.table,
		Index:    service.TableIndex{Name: marker + "ab", Columns: []service.IndexCol{{Name: "a"}, {Name: "b"}}},
	}); err != nil {
		t.Fatalf("%s/%s create compound table index: %v", tenantID, db, err)
	}
	// The control: the tenant's own store serves the compound definition.
	def, err := tables.GetTable(ctx, db, d.table)
	if err != nil {
		t.Fatalf("%s/%s get table: %v", tenantID, db, err)
	}
	found := false
	for _, ix := range def.Indexes {
		found = found || (ix.Name == marker+"ab" && len(ix.Columns) == 2)
	}
	if !found {
		t.Fatalf("%s/%s: table %s has indexes %+v, want the two-column %s", tenantID, db, d.table, def.Indexes, marker+"ab")
	}
	return d
}

// tenantIndexNames lists the indexes the tenant database's own index service
// serves: the catalog of the store the tenant's data lives in.
func tenantIndexNames(t *testing.T, n *qrdbnode.Node, tenantID, db string) []string {
	t.Helper()
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), tenantID), db)
	idx, err := n.Server().ServiceRegistry().IndexService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s IndexService: %v", tenantID, db, err)
	}
	names, err := idx.ListIndexes(ctx)
	if err != nil {
		t.Fatalf("%s/%s list indexes: %v", tenantID, db, err)
	}
	return names
}

func containsPart(names []string, part string) bool {
	for _, name := range names {
		if strings.Contains(name, part) {
			return true
		}
	}
	return false
}

// requireNoIndexResidue fails on any index the system shard's engine holds
// for a tenant (its index catalog), and on any system-shard key of the
// tenant's namespace or marker (the table records that carry the compound
// index definitions, and the collection records).
func requireNoIndexResidue(t *testing.T, n *qrdbnode.Node, data ...tenantIndexes) {
	t.Helper()
	sysCtx := context.Background()
	sysIndexes, err := n.Services().Index.ListIndexes(sysCtx)
	if err != nil {
		t.Fatalf("list the system shard's indexes: %v", err)
	}
	sysKeys, err := n.Services().MVCC.ListAll(sysCtx, "")
	if err != nil {
		t.Fatalf("list the system shard: %v", err)
	}
	for _, d := range data {
		ns := tenant.ComposeNamespace(d.tenantID, d.db)
		for _, name := range sysIndexes {
			if strings.HasPrefix(name, ns) || strings.Contains(name, d.marker) {
				t.Errorf("%s: the system shard's index catalog holds %q", d.tenantID, name)
			}
		}
		for _, key := range sysKeys {
			if strings.HasPrefix(key, ns) || strings.Contains(key, d.marker) {
				t.Errorf("%s: the system shard holds %q", d.tenantID, key)
			}
		}
	}
}

// TestTenantHome_IndexCatalogResidue_StandaloneAndRaft: two barrier tenants
// create a secondary index, an indexed collection and a table with a
// two-column index. Each tenant's own index service lists its indexes (the
// control), the system shard's index catalog and keyspace hold none of
// them, and a dropped collection's index leaves the tenant's home while the
// other tenant's indexes stay.
func TestTenantHome_IndexCatalogResidue_StandaloneAndRaft(t *testing.T) {
	for _, mode := range homeModes() {
		t.Run(mode.name, func(t *testing.T) {
			n, _ := openResidueNode(t, mode)
			var written []tenantIndexes
			for _, id := range []string{"idxres-acme", "idxres-beta"} {
				onboardHomeTenant(t, n, id, tenant.IsolationBarrier)
				db := strings.TrimPrefix(id, "idxres-") + "db"
				createTenantDB(t, n, id, db)
				d := writeTenantIndexes(t, n, id, db)
				names := tenantIndexNames(t, n, id, db)
				if !containsPart(names, d.standalone) || !containsPart(names, d.collection) {
					t.Fatalf("%s: the tenant's indexes = %v, want %q and the index of %q", id, names, d.standalone, d.collection)
				}
				written = append(written, d)
			}
			// Neither tenant's index service serves the other's indexes.
			for i, d := range written {
				other := written[1-i]
				if names := tenantIndexNames(t, n, d.tenantID, d.db); containsPart(names, other.marker) {
					t.Fatalf("%s: its index service lists %v, which holds %s's indexes", d.tenantID, names, other.tenantID)
				}
			}
			requireNoIndexResidue(t, n, written...)

			// Dropping a collection removes its index from the tenant's home
			// and from nowhere else.
			dropped := written[0]
			ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), dropped.tenantID), dropped.db)
			cols, err := n.Server().ServiceRegistry().CollectionService(dropped.tenantID, dropped.db)
			if err != nil {
				t.Fatalf("CollectionService: %v", err)
			}
			if err := cols.DropCollection(ctx, &service.DropCollectionRequest{Name: dropped.collection, Database: dropped.db}); err != nil {
				t.Fatalf("drop collection: %v", err)
			}
			deadline := time.Now().Add(time.Minute)
			for containsPart(tenantIndexNames(t, n, dropped.tenantID, dropped.db), dropped.collection) && time.Now().Before(deadline) {
				time.Sleep(200 * time.Millisecond)
			}
			if names := tenantIndexNames(t, n, dropped.tenantID, dropped.db); containsPart(names, dropped.collection) {
				t.Fatalf("the dropped collection's index is still in the tenant's home: %v", names)
			} else if !containsPart(names, dropped.standalone) {
				t.Fatalf("the drop took the tenant's other index: %v", names)
			}
			kept := written[1]
			if names := tenantIndexNames(t, n, kept.tenantID, kept.db); !containsPart(names, kept.collection) {
				t.Fatalf("the other tenant lost its collection index: %v", names)
			}
			requireNoIndexResidue(t, n, written...)
		})
	}
}
