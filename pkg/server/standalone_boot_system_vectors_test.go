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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// A boot restore runs the system unit before the node's vector store
// exists. The system unit's vector part is held until the store is
// attached and then goes in, so the system tenant's namespaces come back.
func TestStandaloneUnits_BootRestoreStagesSystemVectorsUntilTheStoreIsAttached(t *testing.T) {
	ctx := context.Background()
	src := NewStandaloneUnits(nil)
	src.AttachSystem(memory.NewStorage(), nopFencer{})
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, ctx, srcVectors, "sysemb")
	want := searchVectors(t, ctx, srcVectors, "sysemb")
	if len(want) != 5 {
		t.Fatalf("source search = %v; want 5 hits", want)
	}
	unit := service.BackupUnit{Kind: service.BackupUnitSystem}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the system unit", capture, err)
	}

	dst := NewStandaloneUnits(nil)
	dst.BeginBootRestore(nil)
	dst.AttachSystem(memory.NewStorage(), nil)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("boot RestoreUnit of the system unit: %v", err)
	}
	dstVectors := newMemoryVectorService(t)
	attachVectorService(t, dst, dstVectors)
	if err := dst.ImportStagedVectors(ctx); err != nil {
		t.Fatalf("ImportStagedVectors: %v", err)
	}
	dst.EndBootRestore()
	if got := searchVectors(t, ctx, dstVectors, "sysemb"); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %v; want %v", got, want)
	}
}

// A boot restore whose system unit holds vectors fails on a node that
// never attaches a vector store, rather than dropping the namespaces.
func TestStandaloneUnits_BootRestoreWithSystemVectorsAndNoStoreFails(t *testing.T) {
	ctx := context.Background()
	src := NewStandaloneUnits(nil)
	src.AttachSystem(memory.NewStorage(), nopFencer{})
	srcVectors := newMemoryVectorService(t)
	attachVectorService(t, src, srcVectors)
	seedVectors(t, ctx, srcVectors, "sysemb")
	unit := service.BackupUnit{Kind: service.BackupUnitSystem}
	capture, err := src.Provider("").Capture(ctx, []service.BackupUnit{unit})
	if err != nil || len(capture.Units) != 1 {
		t.Fatalf("Capture = %v, %v; want the system unit", capture, err)
	}

	dst := NewStandaloneUnits(nil)
	dst.BeginBootRestore(nil)
	dst.AttachSystem(memory.NewStorage(), nil)
	if err := dst.Provider("").RestoreUnit(ctx, unit, capture.Units[0].Data); err != nil {
		t.Fatalf("boot RestoreUnit of the system unit: %v", err)
	}
	if err := dst.ImportStagedVectors(ctx); err == nil {
		t.Fatal("ImportStagedVectors with no vector store = nil; want an error")
	}
}
