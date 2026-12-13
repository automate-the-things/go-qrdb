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

package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// A database's guarded writes compare its drop-fence marker against the
// incarnation its catalog record names. A database selection carries the
// marker with the database, so the restored database takes a guarded
// write through an engine reopened over the restored store.
func TestStandaloneUnits_DatabaseSelectionCarriesTheFenceMarker(t *testing.T) {
	ctx := context.Background()
	srcStore := memory.NewStorage()
	kv := kvOver(t, srcStore)
	marker := service.DropFenceKey(tenantid.System, "db1")
	db1 := string(SystemDatabasePrefix("db1")[0])
	if err := kv.Put(ctx, marker, []byte("inc-1")); err != nil {
		t.Fatalf("mark db1 live: %v", err)
	}
	if err := kv.Put(ctx, db1+"a", []byte("a1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	src := NewStandaloneUnits([]string{"db1"})
	src.AttachSystem(srcStore, nopFencer{})
	unit := service.BackupUnit{Kind: service.BackupUnitSystem, Databases: []string{"db1"}}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}

	dstStore := memory.NewStorage()
	dst := NewStandaloneUnits([]string{"db1"})
	dst.AttachSystem(dstStore, nopFencer{})
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("RestoreUnit: %v", err)
	}

	restored := kvOver(t, dstStore)
	if got, err := restored.Get(ctx, marker); err != nil || string(got) != "inc-1" {
		t.Fatalf("restored fence marker = %q, %v; want inc-1", got, err)
	}
	guard, err := service.DropFenceGuard(tenantid.System, "db1", "inc-1")
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	if err := restored.Put(service.WithWriteGuard(ctx, guard), db1+"b", []byte("b1")); err != nil {
		t.Fatalf("guarded write to the restored database: %v", err)
	}
}
