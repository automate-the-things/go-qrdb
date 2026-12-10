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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// homeMigrationFixture is a barrier tenant "acme" with a credential-free
// ("none") barrier on a standalone node: its home engine and vector store at
// its pool data root, and the tenant registry the tenant-scope encryption
// migration runs through, wired to them the way BuildTenantInfra wires it.
func homeMigrationFixture(t *testing.T) (*seal.BarrierRegistry, string, *LocalHomeEngines, *TenantVectors, *TenantHostRegistry) {
	t.Helper()
	ctx := context.Background()
	reg := newVolumePooledRegistryWith(t, seal.NewNoneStrategy())
	if _, err := reg.RegisterBarrierTenant(ctx, "acme", false); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	dataRoot, err := reg.LocalTenantDataRoot(ctx, "acme")
	if err != nil {
		t.Fatalf("LocalTenantDataRoot: %v", err)
	}
	homes, vectors := newPoolHomes(t, reg)
	hostReg := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	hostReg.homes = &TenantInfra{Hosts: hostReg, Homes: homes, Vectors: vectors}
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	return reg, dataRoot, homes, vectors, hostReg
}

// newPoolHomes builds Pebble homes and vector stores at each tenant's pool
// data root.
func newPoolHomes(t *testing.T, reg *seal.BarrierRegistry) (*LocalHomeEngines, *TenantVectors) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	vectors := NewTenantVectors(TenantVectorsConfig{Barriers: reg, DataRoot: reg.LocalTenantDataRoot, MaxOpen: 4, Logger: log})
	homes, err := NewLocalHomeEngines(LocalHomeEnginesConfig{
		Barriers:    reg,
		DataRoot:    reg.LocalTenantDataRoot,
		NodeBackend: database.BackendPebble,
		MaxOpen:     4,
		Vectors:     vectors,
		Logger:      log,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = homes.CloseAll()
		_ = vectors.CloseAll()
	})
	return homes, vectors
}

// seedHome writes n KV pairs and one vector into acme's home.
func seedHome(t *testing.T, homes *LocalHomeEngines, n int) {
	t.Helper()
	ctx := tenantCtx("acme")
	s := mustServices(t, homes, "acme")
	for i := 0; i < n; i++ {
		if err := s.KV.Put(ctx, fmt.Sprintf("k%03d", i), []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if _, err := s.Vector.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: "emb", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("CreateNamespace: %v", err)
	}
	if _, err := s.Vector.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: "emb", ID: 7, Vector: []float32{1, 0}}); err != nil {
		t.Fatalf("UpsertVector: %v", err)
	}
}

// requireHomeData reads back what seedHome wrote.
func requireHomeData(t *testing.T, homes *LocalHomeEngines, n int, when string) {
	t.Helper()
	ctx := tenantCtx("acme")
	s := mustServices(t, homes, "acme")
	for i := 0; i < n; i++ {
		if got, err := s.KV.Get(ctx, fmt.Sprintf("k%03d", i)); err != nil || string(got) != fmt.Sprint(i) {
			t.Fatalf("%s: k%03d = %q, %v (DATA LOSS)", when, i, got, err)
		}
	}
	got, err := s.Vector.GetVector(ctx, &service.GetVectorRequest{Namespace: "emb", ID: 7, IncludeVector: true})
	if err != nil || !got.Found || len(got.Vector) != 2 {
		t.Fatalf("%s: GetVector = %+v, %v (DATA LOSS)", when, got, err)
	}
}

// The tenant-scope encryption migration of a barrier tenant re-encrypts its
// home engine and vector store under the keyed barrier: both stay closed
// while their files are copied, the home reopens under the new barrier, and
// a fresh node reads every record back from disk with the new key.
func TestLocalHomeEngines_EncryptionMigrationReencryptsHome(t *testing.T) {
	ctx := context.Background()
	reg, root, homes, vectors, hostReg := homeMigrationFixture(t)
	const n = 200
	seedHome(t, homes, n)
	for _, dir := range []string{filepath.Join(root, "databases", "pebble"), filepath.Join(root, "vector")} {
		if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
			t.Fatalf("store %s before the migration: %v", dir, err)
		}
	}
	before, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}

	var copying bool
	hostReg.onMigrationPhase = func(id string, phase seal.MigrationPhase) {
		if phase != seal.PhaseCopying {
			return
		}
		copying = true
		if _, err := homes.Services(tenantCtx(id), id); !errors.Is(err, ErrTenantFenced) {
			t.Errorf("home Services while copying = %v, want ErrTenantFenced", err)
		}
		_, err := vectors.Service(id).GetVector(tenantCtx(id), &service.GetVectorRequest{Namespace: "emb", ID: 7})
		if !errors.Is(err, ErrTenantFenced) {
			t.Errorf("vector GetVector while copying = %v, want ErrTenantFenced", err)
		}
	}
	if err := hostReg.MigrateEncryption(ctx, "acme", passphraseMigration(ctx)); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}
	if !copying {
		t.Fatal("the migration never reached the copy phase")
	}
	after, err := reg.GetTenant("acme")
	if err != nil {
		t.Fatalf("GetTenant after: %v", err)
	}
	if after == before || after.Barrier().ActiveStrategy() != seal.StrategyPassphrase {
		t.Fatalf("tenant barrier after the migration: replaced=%v strategy=%s, want a new passphrase barrier",
			after != before, after.Barrier().ActiveStrategy())
	}
	requireHomeData(t, homes, n, "after the migration")

	for _, dir := range []string{
		filepath.Join(root, "databases", "pebble"),
		filepath.Join(root, "vector"),
	} {
		for _, leftover := range []string{dir + database.KeyedDirSuffix, dir + database.BackupDirSuffix} {
			if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("migration left %s behind (stat err %v)", leftover, err)
			}
		}
	}

	// A fresh node over the same files opens them under the keyed barrier
	// only: the bytes on disk were re-encrypted, not just the open handles.
	if err := homes.CloseAll(); err != nil {
		t.Fatalf("CloseAll homes: %v", err)
	}
	if err := vectors.CloseAll(); err != nil {
		t.Fatalf("CloseAll vectors: %v", err)
	}
	reopened, _ := newPoolHomes(t, reg)
	requireHomeData(t, reopened, n, "on a fresh node after the migration")
}

// A volume-pool move closes a barrier tenant's home engine and vector store
// with its barrier and holds them: a request while the move holds the tenant
// is refused, neither store reopens on the source root, and the move's reopen
// serves every record again.
func TestLocalHomeEngines_MoveHoldRefusesThenReopens(t *testing.T) {
	ctx := context.Background()
	reg := newVolumePooledRegistryWith(t, seal.NewNoneStrategy())
	// A system-managed tenant: the move's reopen unseals it again.
	if _, err := reg.RegisterBarrierTenant(ctx, "acme", true); err != nil {
		t.Fatalf("RegisterBarrierTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	homes, vectors := newPoolHomes(t, reg)
	const n = 50
	seedHome(t, homes, n)

	infra := &TenantInfra{Homes: homes, Vectors: vectors}
	closer, err := NewMoveStoreCloser(nil, reg, nil, 0, WithMoveTenantHomes(infra))
	if err != nil {
		t.Fatalf("NewMoveStoreCloser: %v", err)
	}
	homes.SetMoveHold(closer)
	vectors.SetMoveHold(closer)

	if err := closer.CloseTenantStores(ctx, "acme"); err != nil {
		t.Fatalf("CloseTenantStores: %v", err)
	}
	if homes.Started("acme") {
		t.Fatal("the move's close left the home open")
	}
	if _, err := homes.Services(tenantCtx("acme"), "acme"); !errors.Is(err, ErrTenantMoveInProgress) {
		t.Fatalf("home Services while held = %v, want ErrTenantMoveInProgress", err)
	}
	if homes.Started("acme") {
		t.Fatal("a request while held reopened the home")
	}
	_, err = vectors.Service("acme").GetVector(tenantCtx("acme"), &service.GetVectorRequest{Namespace: "emb", ID: 7})
	if !errors.Is(err, ErrTenantMoveInProgress) {
		t.Fatalf("vector GetVector while held = %v, want ErrTenantMoveInProgress", err)
	}

	if err := closer.OpenTenantStores(ctx, "acme"); err != nil {
		t.Fatalf("OpenTenantStores: %v", err)
	}
	if closer.HoldsTenant("acme") {
		t.Fatal("the hold outlived the reopen")
	}
	requireHomeData(t, homes, n, "after the move's reopen")
}
