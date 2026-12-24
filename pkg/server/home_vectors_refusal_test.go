// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

package server

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homevector"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// policyTenants is a tenant service that reports the cluster's isolation
// policy.
type policyTenants struct {
	barrierTenants
}

func (*policyTenants) ClusterIsolationPolicy(context.Context) (policy tenant.ClusterIsolationPolicy, err error) {
	return policy, nil
}

// policyVectors records the policy reader it is given.
type policyVectors struct {
	service.VectorServicer
	policy tenant.ClusterIsolationPolicyReader
}

func (v *policyVectors) SetClusterIsolationPolicyReader(p tenant.ClusterIsolationPolicyReader) {
	v.policy = p
}

// TestDatabaseView_HomeVectorsEnforceTheClusterPolicy: a home's vector service
// is given the cluster's isolation policy, as the node's own is, and none when
// the tenant service reports none.
func TestDatabaseView_HomeVectorsEnforceTheClusterPolicy(t *testing.T) {
	n := newHomeNode(t, false)
	vectors := &policyVectors{}
	each := *n.local.each
	each.Vector = vectors
	n.local.each = &each
	info := &tenant.TenantInfo{ID: homeTenant, IsolationType: tenant.IsolationBarrier}
	reg := n.registry()
	view := func() {
		t.Helper()
		if svcs, err := reg.databaseView(n.raw, homeTenant, tenant.DefaultDatabase, info, databaseFence{}); err != nil || svcs == nil {
			t.Fatalf("databaseView = %v, %v", svcs, err)
		}
	}

	view()
	if vectors.policy != nil {
		t.Errorf("policy = %v from a tenant service that reports none", vectors.policy)
	}
	tenants := &policyTenants{barrierTenants{isolationTenantServicer{isolation: tenant.IsolationBarrier}}}
	reg.tenantSvc = tenants
	view()
	if vectors.policy != tenant.ClusterIsolationPolicyReader(tenants) {
		t.Errorf("policy = %v, want the tenant service", vectors.policy)
	}
}

// TestStoreResolver_ReclaimReleasesARefusedHome: a home that opens but does
// not publish the engines its databases are served from is not reclaimed, and
// the refusal leaves nothing holding it.
func TestStoreResolver_ReclaimReleasesARefusedHome(t *testing.T) {
	homes := &fakeLocalHomes{svcs: &DatabaseServices{KV: newMockKVService()}}
	reg := newVolumePooledRegistry(t)
	homecoord.SetHomeServices(reg, &refusingHomes{fakeLocalHomes: homes, err: errHomeSealed})
	r := &storeResolver{homes: reg, homesOnly: true, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationBarrier}, systemTenant: tenantid.System}

	target, release, ok, err := r.HomeReclaimTarget(context.Background(), homeTenant)
	if ok || release != nil || target.KV != nil || !errors.Is(err, errHomeSealed) {
		t.Errorf("HomeReclaimTarget = (%+v, %v, %v), want errHomeSealed", target, ok, err)
	}
	if homes.opens != 1 || homes.held != 0 {
		t.Errorf("the home was opened %d times and is held %d times, want 1 and 0", homes.opens, homes.held)
	}
}

// badPathHolder holds a home whose directory cannot be looked up.
type badPathHolder struct {
	countingHomeHolder
	dir string
}

func (h *badPathHolder) HoldHome(tenantID string) (string, func(), error) {
	_, release, err := h.countingHomeHolder.HoldHome(tenantID)
	return h.dir, release, err
}

// TestMigrateEncryption_HomeVectorsUnknown: a migration that cannot find out
// whether the home has vectors stops before it mints a key, and gives the home
// back.
func TestMigrateEncryption_HomeVectorsUnknown(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, _ := migrateTestTenant(t, "vt")
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	holder := &badPathHolder{dir: filepath.Join(t.TempDir(), "\x00", "store")}
	hostReg.SetLocalHomeHolder(holder)
	err := hostReg.MigrateEncryption(ctx, "vt", seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("home-vectors-unknown")),
	})
	var herr *TenantHostError
	if !errors.As(err, &herr) || herr.Op != "migrate-home-vectors" {
		t.Errorf("MigrateEncryption = %v, want a migrate-home-vectors failure", err)
	}
	if got := tenantStrategy(t, reg, "vt"); got != seal.StrategyNone {
		t.Errorf("strategy = %q after the failure, want none", got)
	}
	if holder.held.Load() != 1 || holder.released.Load() != 1 {
		t.Errorf("home holds = %d, releases = %d, want 1 and 1", holder.held.Load(), holder.released.Load())
	}
}

// startedShard returns the shard f runs for (tenantID, db).
func startedShard(t *testing.T, f *RaftBackendFactory, tenantID, db string) *raftShard {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.shards[raftShardKey{tenantID: tenantID, database: db}]
	if rs == nil {
		t.Fatalf("no shard of %s/%s is started", tenantID, db)
	}
	return rs
}

// raftErrorOp returns the operation of the RaftBackendError in err.
func raftErrorOp(err error) string {
	var rerr *RaftBackendError
	if errors.As(err, &rerr) {
		return rerr.Op
	}
	return ""
}

// TestAttachVectors_NeedsALogger: a home group is given no vector store and no
// vector service when the store has nothing to log through.
func TestAttachVectors_NeedsALogger(t *testing.T) {
	f := &RaftBackendFactory{logger: &slog.Logger{}}
	rs := &raftShard{tenantID: homeTenant, database: database.TenantHomeName, services: &DatabaseServices{}}
	err := f.attachVectors(rs, nil)
	var nilHandler *logger.NilHandlerError
	if !errors.As(err, &nilHandler) || raftErrorOp(err) != "vectors" {
		t.Errorf("attachVectors = %v, want a NilHandlerError", err)
	}
	if rs.vectors != nil || rs.services.Vector != nil {
		t.Error("the refused group was given a vector store")
	}
}

// failingVectors returns an open vector store whose files fail to be written,
// synced and closed once armed is set.
func failingVectors(t *testing.T, b *seal.StorageBarrier, armed *atomic.Bool) *homevector.Store {
	t.Helper()
	log, err := logger.NewWithHandler(volTestLogger().Handler(), logger.LogConfig{})
	if err != nil {
		t.Fatalf("logger: %v", err)
	}
	store := homevector.New(homevector.Config{
		Dir:     t.TempDir(),
		Barrier: b,
		Logger:  logger.NewAdapter(log),
		Caches: func(o *pebble.Options) {
			base := o.FS
			if base == nil {
				base = vfs.Default
			}
			o.FS = errorfs.Wrap(base, errorfs.InjectorFunc(func(op errorfs.Op) error {
				if !armed.Load() {
					return nil
				}
				switch op.Kind {
				case errorfs.OpFileWrite, errorfs.OpFileSync, errorfs.OpFileSyncData, errorfs.OpFileSyncTo, errorfs.OpFileClose:
					return errorfs.ErrInjected
				}
				return nil
			}))
		},
	})
	if _, err := store.Open(); err != nil {
		t.Fatalf("open vectors: %v", err)
	}
	return store
}

// TestStopShard_ReportsVectorAndShardFailures: a vector store that does not
// close is reported although the shard stopped, and a shard that does not stop
// does not hide it.
func TestStopShard_ReportsVectorAndShardFailures(t *testing.T) {
	reg, hostReg, dataRoot := migrateTestTenant(t, "vt-stop")
	f := migrateTestTenantShard(t, reg, hostReg, "vt-stop", dataRoot, "home", 2303)
	tb, err := reg.GetTenant("vt-stop")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	rs := startedShard(t, f, "vt-stop", "home")

	var armed atomic.Bool
	rs.vectors = failingVectors(t, tb.Barrier(), &armed)
	armed.Store(true)
	err = f.stopShard(rs)
	if !errors.Is(err, errorfs.ErrInjected) || raftErrorOp(err) != "close-vectors" {
		t.Errorf("stopShard = %v, want the close-vectors failure alone", err)
	}

	armed.Store(false)
	rs.vectors = failingVectors(t, tb.Barrier(), &armed)
	armed.Store(true)
	err = f.stopShard(rs) // the host no longer runs it
	if !errors.Is(err, errorfs.ErrInjected) || raftErrorOp(err) != "stop-shard" {
		t.Errorf("stopShard of a stopped shard = %v, want the stop-shard and close-vectors failures", err)
	}
}

// TestRetireShard_RemovesItsVectors: a dropped incarnation's vectors are
// removed with its state machine, and another incarnation's stay.
func TestRetireShard_RemovesItsVectors(t *testing.T) {
	reg, hostReg, dataRoot := migrateTestTenant(t, "vt-retire")
	f := migrateTestTenantShard(t, reg, hostReg, "vt-retire", dataRoot, "home", 2304)
	rs := startedShard(t, f, "vt-retire", "home")
	other := filepath.Join(rs.dataDir, "vector-9999")
	for _, dir := range []string{rs.vectorStoreDir(), other} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
	}
	f.retireShard(rs)
	if exists, err := dirExists(rs.vectorStoreDir()); exists || err != nil {
		t.Errorf("the retired shard's vectors: exists=%v, %v", exists, err)
	}
	if exists, err := dirExists(other); !exists || err != nil {
		t.Errorf("another incarnation's vectors: exists=%v, %v", exists, err)
	}
}

// TestTenantShardRecode_VectorFailures: a recode refuses a vector store it
// cannot find out about, cannot copy, or whose copy lacks a record.
func TestTenantShardRecode_VectorFailures(t *testing.T) {
	ctx := context.Background()
	reg, hostReg, dataRoot := migrateTestTenant(t, "vt-vec")
	f := migrateTestTenantShard(t, reg, hostReg, "vt-vec", dataRoot, "home", 2305)
	tb, err := reg.GetTenant("vt-vec")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	b := tb.Barrier()
	shard, err := f.Services(ctx, "vt-vec", "home")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := shard.KV.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	r := f.beginTenantShardRecode("vt-vec")
	t.Cleanup(func() { _ = r.Release(ctx, false) })
	vecDir := r.shards[0].vecDir
	r.shards[0].vecDir = filepath.Join(vecDir, "\x00")
	if err := r.Quiesce(); err == nil || raftErrorOp(err) != "migrate-quiesce" {
		t.Errorf("Quiesce = %v, want a migrate-quiesce failure", err)
	}
	r.shards[0].vecDir = vecDir
	// The state machine's records stand in for a vector store's.
	if n, err := database.ReencryptPebbleStore(ctx, r.shards[0].smDir, atrest.New(b), vecDir, atrest.New(b)); err != nil || n == 0 {
		t.Fatalf("seed the vector store = %d, %v", n, err)
	}
	if err := r.Quiesce(); err != nil || !r.shards[0].hasVectors {
		t.Fatalf("Quiesce = %v, hasVectors = %v", err, r.shards[0].hasVectors)
	}

	boom := errors.New("boom")
	checkpoint := func([]database.StagedSnapshot) error { return nil }
	// vectorRecode copies every store but the vectors', which it hands to fn.
	vectorRecode := func(fn func(dst string) error) recodeFunc {
		return func(ctx context.Context, src string, srcEnc *atrest.Encryptor, dst string, dstEnc *atrest.Encryptor) (int64, error) {
			if src == vecDir {
				return 0, fn(dst)
			}
			return database.ReencryptPebbleStore(ctx, src, srcEnc, dst, dstEnc)
		}
	}
	err = r.Copy(ctx, b, b, vectorRecode(func(string) error { return boom }), checkpoint)
	if !errors.Is(err, boom) || raftErrorOp(err) != "migrate-recode-vectors" {
		t.Errorf("Copy = %v, want a migrate-recode-vectors failure", err)
	}
	empty := filepath.Join(t.TempDir(), "empty")
	db, err := pebble.Open(empty, &pebble.Options{FS: pebblestore.WrapVFS(vfs.Default, atrest.New(b).Wrap)})
	if err != nil {
		t.Fatalf("open an empty store: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close the empty store: %v", err)
	}
	if err := r.Copy(ctx, b, b, vectorRecode(func(dst string) error { return os.Rename(empty, dst) }), checkpoint); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if err := r.Verify(ctx, b, b); err == nil || raftErrorOp(err) != "migrate-verify-vectors" {
		t.Errorf("Verify of a copy that lacks records = %v, want a migrate-verify-vectors failure", err)
	}
	r.Discard()
}
