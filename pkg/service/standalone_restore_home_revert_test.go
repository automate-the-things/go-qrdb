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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A restore into a tenant that already exists commits the selection's
// records to the tenant's own store before its databases open. When a later
// step fails, those records come back out and the store's earlier records
// stay as they were: the failed restore leaves the tenant as it found it.
func TestLoadUnit_FailedRestoreIntoAnExistingTenantTakesItsRecordsBack(t *testing.T) {
	ctx := context.Background()
	st := memory.NewStorage()
	if err := st.Set([]byte("other/x"), []byte("keep")); err != nil {
		t.Fatal(err)
	}
	dbUnit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	err := loadUnit(ctx, StandaloneUnitSource{Unit: dbUnit, Store: st, DatabasePrefix: dbPrefix,
		Catalog: restoreCatalog{}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
		encodeUnitParts(records("default/k", "v"), nil, []byte("record"), nil), openFence())
	if !errors.Is(err, errCaptureFault) {
		t.Fatalf("loadUnit = %v, want the open fault", err)
	}
	if v, gerr := st.Get([]byte("default/k")); gerr != nil || v != nil {
		t.Fatalf("restored record after the failed restore = %q (%v), want none", v, gerr)
	}
	if v, gerr := st.Get([]byte("other/x")); gerr != nil || string(v) != "keep" {
		t.Fatalf("earlier record after the failed restore = %q (%v), want keep", v, gerr)
	}
}
