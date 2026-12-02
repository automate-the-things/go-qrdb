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
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// wholeNodeFixture is an initialized node barrier with one system-managed
// (auto-unseal) tenant and one self-managed tenant, both unsealed, and the
// node's (inactive) cluster sealer with its stream registry.
type wholeNodeFixture struct {
	reg      *seal.BarrierRegistry
	dbs      *database.Manager
	deferred *clusterseal.Deferred
	svc      BarrierServicer
}

const wholeNodePass = "whole-node-pass"

func newWholeNodeFixture(t *testing.T) *wholeNodeFixture {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	strategy := seal.NewDeferredSoftwareStrategy()
	sys, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "sys/root"}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	if err := sys.Initialize(ctx, seal.MustCredentials(context.Background(), []byte(wholeNodePass))); err != nil {
		t.Fatal(err)
	}
	reg, err := seal.NewBarrierRegistry(logger, sys)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	if _, err := reg.RegisterTenant(ctx, "auto", seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/auto/root"}, seal.NewSystemBarrierStrategy(sys)); err != nil {
		t.Fatal(err)
	}
	if err := reg.InitializeTenant(ctx, "auto", seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterTenantDefault("self"); err != nil {
		t.Fatal(err)
	}
	if err := reg.InitializeTenant(ctx, "self", seal.MustCredentials(context.Background(), []byte("self-pass"))); err != nil {
		t.Fatal(err)
	}
	dbs := newPassphraseDatabases(t, sys)
	deferred := clusterseal.NewDeferred()
	svc := NewBarrierService(sys, WithClusterSealer(deferred), WithBarrierRegistry(reg), WithBarrierDatabases(dbs))
	return &wholeNodeFixture{reg: reg, dbs: dbs, deferred: deferred, svc: svc}
}

// requireAllSealed fails unless the node barrier and every tenant barrier are
// sealed with their keys -- the epoch barrier's root key and DEKs -- wiped.
func (f *wholeNodeFixture) requireAllSealed(t *testing.T) {
	t.Helper()
	if !f.reg.SystemBarrier().IsSealed() {
		t.Fatal("the system barrier is unsealed")
	}
	ids := f.reg.ListTenants()
	if len(ids) != 2 {
		t.Fatalf("tenants = %v, want auto and self", ids)
	}
	for _, id := range ids {
		tb, err := f.reg.GetTenant(id)
		if err != nil {
			t.Fatal(err)
		}
		if !tb.IsSealed() {
			t.Fatalf("tenant %s is unsealed after the system seal", id)
		}
		if !tb.Barrier().EpochBarrier().IsSealed() {
			t.Fatalf("tenant %s still holds its keys in memory after the system seal", id)
		}
	}
	if !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the database still holds its key in memory after the system seal")
	}
}

// TestBarrierSeal_SealsTheWholeNode pins the owner's ruling: a system-barrier
// seal seals every tenant barrier on the node and wipes their keys, ends the
// tenants' open streams, and on unseal brings the system-managed tenants back
// while the self-managed one stays sealed for its own admin. The Shamir seal
// vote's commit seals through the same function (BarrierService.seal) as the
// single-admin seal exercised here.
func TestBarrierSeal_SealsTheWholeNode(t *testing.T) {
	f := newWholeNodeFixture(t)
	ctx := context.Background()
	streams := f.deferred.Streams()
	autoStream, err := streams.SubscribeTenantServing("auto", nil)
	if err != nil {
		t.Fatal(err)
	}
	selfStream, err := streams.SubscribeServing("self", "ledger", nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := f.svc.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	f.requireAllSealed(t)
	for name, sub := range map[string]*clusterseal.Subscription{"auto": autoStream, "self": selfStream} {
		select {
		case <-sub.Done():
		default:
			t.Fatalf("tenant %s's open stream outlived the system seal", name)
		}
	}

	if err := f.svc.BarrierUnseal(ctx, []byte(wholeNodePass)); err != nil {
		t.Fatalf("BarrierUnseal: %v", err)
	}
	auto, _ := f.reg.GetTenant("auto")
	self, _ := f.reg.GetTenant("self")
	if auto.IsSealed() {
		t.Fatal("the system-managed tenant stayed sealed after the system unseal")
	}
	if !self.IsSealed() {
		t.Fatal("the self-managed tenant was unsealed by the system unseal")
	}
	if !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the passphrase database was unsealed by the system unseal")
	}
	if err := f.dbs.BarrierManager().UnsealDatabase(ctx, "secure", "acme", seal.MustCredentials(context.Background(), []byte("db-pass"))); err != nil {
		t.Fatalf("owner unseal of the database after the node unseal: %v", err)
	}
	if databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the database stayed sealed after its owner's unseal")
	}
}

// TestSealWholeNode_SealsEveryPartAndJoinsErrors: the one whole-node seal
// seals the databases and the system barrier when there is no registry, and
// runs every part when one fails.
func TestSealWholeNode_SealsEveryPartAndJoinsErrors(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	if err := SealWholeNode(context.Background(), nil, nil, sys, f.dbs); err != nil {
		t.Fatalf("SealWholeNode: %v", err)
	}
	if !sys.IsSealed() || !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the system barrier or the database kept its key")
	}

	boom := errors.New("boom")
	g := newWholeNodeFixture(t)
	err := SealWholeNode(context.Background(), nil, g.reg, nil, failingDatabases{err: boom})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the database half's error", err)
	}
	if !g.reg.SystemBarrier().IsSealed() {
		t.Fatal("a failing database half stopped the rest of the node seal")
	}
	if err := SealWholeNode(context.Background(), nil, nil, nil, nil); err != nil {
		t.Fatalf("SealWholeNode with nothing to seal: %v", err)
	}
}

// recordingPauser is a ShardPauser that records, at the moment it is asked to
// pause, whether the node still held its keys, and fails with err.
type recordingPauser struct {
	sys *seal.StorageBarrier
	dbs *database.Manager
	t   *testing.T

	calls           int
	aborts          int
	sysKeyHeld      bool
	databaseKeyHeld bool
	err             error
}

var _ ShardPauser = (*recordingPauser)(nil)

func (p *recordingPauser) AbortPause(context.Context, uint64) { p.aborts++ }

func (p *recordingPauser) PauseShards(context.Context) (uint64, error) {
	p.calls++
	p.sysKeyHeld = !p.sys.IsSealed()
	if p.dbs != nil {
		p.databaseKeyHeld = !databaseKeyWiped(p.t, p.dbs, "secure")
	}
	return uint64(p.calls), p.err
}

func TestSealWholeNode_PausesTheShardsBeforeAnyKeyGoes(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	p := &recordingPauser{sys: sys, dbs: f.dbs, t: t}
	if err := SealWholeNode(context.Background(), p, f.reg, nil, f.dbs); err != nil {
		t.Fatalf("SealWholeNode: %v", err)
	}
	if p.calls != 1 {
		t.Fatalf("PauseShards ran %d times, want 1", p.calls)
	}
	if !p.sysKeyHeld || !p.databaseKeyHeld {
		t.Fatalf("a key was gone before the shards paused: system held %v, database held %v",
			p.sysKeyHeld, p.databaseKeyHeld)
	}
	f.requireAllSealed(t)
}

func TestSealWholeNode_AFailedPauseStillWipesTheKeys(t *testing.T) {
	f := newWholeNodeFixture(t)
	refused := errors.New("pause refused")
	p := &recordingPauser{sys: f.reg.SystemBarrier(), err: refused}
	if err := SealWholeNode(context.Background(), p, f.reg, nil, f.dbs); !errors.Is(err, refused) {
		t.Fatalf("SealWholeNode = %v, want the pause's error", err)
	}
	f.requireAllSealed(t)
}

func TestBarrierSeal_PausesThroughTheShardPauser(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	p := &recordingPauser{sys: sys}
	svc := NewBarrierService(sys, WithBarrierRegistry(f.reg), WithBarrierDatabases(f.dbs), WithShardPauser(p))
	if err := svc.BarrierSeal(context.Background()); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	if p.calls != 1 || !p.sysKeyHeld {
		t.Fatalf("BarrierSeal paused %d times, system key held %v; want once, before the wipe", p.calls, p.sysKeyHeld)
	}
	f.requireAllSealed(t)
}

// failingDatabases is a database half whose seal fails.
type failingDatabases struct{ err error }

func (f failingDatabases) SealBarrierDatabases() error { return f.err }
