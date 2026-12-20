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
