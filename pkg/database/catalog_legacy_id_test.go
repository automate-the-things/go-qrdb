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

package database

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestKVCatalog_RecordWithoutIDReadsItsNameAsID is the catalog half of the
// rolling upgrade: a record written before database ids existed has no id,
// and reads with its name as its id -- the key the placement table of that
// version stored the database's entry under -- in Get and in ListTenant.
func TestKVCatalog_RecordWithoutIDReadsItsNameAsID(t *testing.T) {
	ctx := context.Background()
	system := kvstore.NewMemoryKVStore()
	cat, err := NewKVCatalog(system, nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	const legacy = `{"tenant_id":"acme","name":"orders","backend":"raft"}`
	if err := system.Put(ctx, CatalogKey("acme", "orders"), []byte(legacy)); err != nil {
		t.Fatalf("Put legacy record: %v", err)
	}
	meta, err := cat.Get(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if meta.ID != "orders" {
		t.Fatalf("Get: ID = %q, want the name orders", meta.ID)
	}
	metas, err := cat.ListTenant(ctx, "acme")
	if err != nil {
		t.Fatalf("ListTenant: %v", err)
	}
	if len(metas) != 1 || metas[0].ID != "orders" {
		t.Fatalf("ListTenant = %+v, want orders with ID orders", metas)
	}
}
