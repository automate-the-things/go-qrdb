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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
)

// heldSwapFailure is a volume tenant "vt" whose migration's store swap
// failed past the journal's commit: its home hold is retained, its Host is
// closed and its barrier released, as an in-process recovery begins.
type heldSwapFailure struct {
	reg      *seal.BarrierRegistry
	hostReg  *TenantHostRegistry
	opts     seal.MigrationOptions
	holder   *countingHomeHolder
	dataRoot string
}

// newHeldSwapFailure runs the failed migration of heldSwapFailure.
func newHeldSwapFailure(t *testing.T) *heldSwapFailure {
	t.Helper()
	ctx := context.Background()
	reg, hostReg, dataRoot := migrateTestTenant(t, "vt")
	svcs, err := hostReg.Services(ctx, "vt")
	if err != nil {
		t.Fatalf("Services: %v", err)
	}
	if err := svcs.KV.Put(ctx, "kv-key", []byte("kv-value")); err != nil {
		t.Fatalf("KV.Put: %v", err)
	}
	holder := &countingHomeHolder{}
	hostReg.SetLocalHomeHolder(holder)
	swapErr := errors.New("injected swap failure")
	hostReg.swapStoreDir = func(string) error { return swapErr }
	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte("review10-retained-home")),
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, swapErr) {
		t.Fatalf("MigrateEncryption = %v; want the injected swap failure", err)
	}
	hostReg.swapStoreDir = nil
	if err := hostReg.CloseAll(); err != nil {
		t.Fatalf("CloseAll: %v", err)
	}
	if err := reg.ReleaseTenant(ctx, "vt"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	if holder.held.Load() != 1 || holder.released.Load() != 0 {
		t.Fatalf("home holds = %d, releases = %d after the failed swap; want the hold kept",
			holder.held.Load(), holder.released.Load())
	}
	return &heldSwapFailure{reg: reg, hostReg: hostReg, opts: opts, holder: holder, dataRoot: dataRoot}
}

// reattach re-registers the tenant over its own store with the journal's
// recoverer attached, sealed: the registration rolls the migration forward.
func (f *heldSwapFailure) reattach(t *testing.T) {
	t.Helper()
	f.reg.Attach(seal.WithMigrationRecoverer(
		func(ctx context.Context, backend seal.StorageBackend, rootKeyPath string) error {
			return database.RecoverInterruptedMigration(ctx, backend, rootKeyPath, nil)
		}))
	if _, _, err := f.reg.ReattachVolumeTenant(context.Background(), "vt", false); err != nil {
		t.Fatalf("ReattachVolumeTenant: %v", err)
	}
}

// unseal unseals the recovered tenant with the migration's credentials.
func (f *heldSwapFailure) unseal(t *testing.T) {
	t.Helper()
	if err := f.reg.UnsealTenant(context.Background(), "vt", f.opts.Credentials); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
}

// retained reports whether the tenant's home hold is still retained.
func (f *heldSwapFailure) retained() bool {
	_, ok := f.hostReg.retainedHomes.Load("vt")
	return ok
}

// journalReads installs a journal read fault that fails while failing
// reports true and counts every read it sees.
func journalReads(t *testing.T, failing *atomic.Bool) *atomic.Int32 {
	t.Helper()
	var reads atomic.Int32
	t.Cleanup(migratefault.SetJournalReadFault(func(string) error {
		reads.Add(1)
		if failing.Load() {
			return errors.New("injected journal read failure")
		}
		return nil
	}))
	return &reads
}

// waitRetained polls cond every 10ms until it holds or 10s pass.
func waitRetained(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after 10s waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The unseal of the barrier recovered over the migration's own store
// releases the retained home hold, once: the journal's recovery rolled the
// migration forward under that barrier.
func TestTenantHostRegistry_RetainedHome_RecoveredUnsealReleasesHold(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	if f.holder.released.Load() != 0 || !f.retained() {
		t.Fatalf("hold released by the sealed reattach (releases %d); want it kept till the unseal",
			f.holder.released.Load())
	}
	f.unseal(t)
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("home releases after the recovered unseal = %d; want 1", got)
	}
	if f.retained() {
		t.Fatal("the released hold is still retained")
	}
	if err := f.reg.SealTenant("vt"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	f.unseal(t)
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("home releases after a second unseal = %d; want the hold released only once", got)
	}
}

// A journal read that fails while the recovered barrier unseals keeps the
// hold and is retried while that barrier stays current: the hold is released
// with no further seal cycle once a read succeeds.
func TestTenantHostRegistry_RetainedHome_RetriesFailedJournalRead(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	var failing atomic.Bool
	failing.Store(true)
	reads := journalReads(t, &failing)

	f.unseal(t)
	waitRetained(t, "a retried journal read", func() bool { return reads.Load() >= 2 })
	if got := f.holder.released.Load(); got != 0 || !f.retained() {
		t.Fatalf("home releases while the journal read fails = %d; want the hold kept", got)
	}
	v, _ := f.hostReg.retainedHomes.Load("vt")
	if n := v.(*retainedHome).retries.Load(); n < 1 {
		t.Fatalf("retries after failed reads = %d; want counted", n)
	}

	failing.Store(false)
	waitRetained(t, "the hold's release after a successful read", func() bool { return f.holder.released.Load() == 1 })
	if f.retained() {
		t.Fatal("the released hold is still retained")
	}
	settled := reads.Load()
	time.Sleep(200 * time.Millisecond)
	if got := reads.Load(); got != settled {
		t.Fatalf("journal reads went on after the release: %d, then %d", settled, got)
	}
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("home releases = %d; want 1", got)
	}
}

// The retry of a failed journal read stops once the barrier it read is no
// longer registered: the released tenant's hold is kept, and no read runs
// against a barrier the tenant no longer has.
func TestTenantHostRegistry_RetainedHome_RetryStopsWhenBarrierReleased(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	var failing atomic.Bool
	failing.Store(true)
	reads := journalReads(t, &failing)

	f.unseal(t)
	if reads.Load() == 0 {
		t.Fatal("the recovered barrier's unseal read no journal")
	}
	if err := f.reg.ReleaseTenant(context.Background(), "vt"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	released := reads.Load()
	failing.Store(false)
	time.Sleep(time.Second)
	if got := reads.Load(); got > released+1 {
		t.Fatalf("journal reads after the barrier's release: %d, then %d; want the retry stopped", released, got)
	}
	if got := f.holder.released.Load(); got != 0 || !f.retained() {
		t.Fatalf("home releases with no barrier registered = %d; want the hold kept", got)
	}
}

// A sealed barrier keeps the hold, and a retry pending when it sealed reads
// no journal; the unseal that follows the seal releases the hold.
func TestTenantHostRegistry_RetainedHome_UnsealAfterSealReleasesHold(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	var failing atomic.Bool
	failing.Store(true)
	reads := journalReads(t, &failing)

	f.unseal(t)
	if err := f.reg.SealTenant("vt"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	sealed := reads.Load()
	failing.Store(false)
	time.Sleep(time.Second)
	if got := reads.Load(); got > sealed+1 {
		t.Fatalf("journal reads while sealed: %d, then %d; want none", sealed, got)
	}
	if got := f.holder.released.Load(); got != 0 || !f.retained() {
		t.Fatalf("home releases while the barrier is sealed = %d; want the hold kept", got)
	}

	f.unseal(t)
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("home releases after the unseal that follows the seal = %d; want 1", got)
	}
	if f.retained() {
		t.Fatal("the released hold is still retained")
	}
}

// A retry scheduled for a hold a newer migration's hold replaced does not
// release that newer hold or release its own twice: the newer hold is
// checked, and released, by its own reads.
func TestTenantHostRegistry_RetainedHome_SupersededHoldRetryStops(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	var failing atomic.Bool
	failing.Store(true)
	reads := journalReads(t, &failing)

	f.unseal(t)
	var newer atomic.Int32
	f.hostReg.retainHomeRelease("vt", nil, f.dataRoot, func() { newer.Add(1) })
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("releases of the replaced hold = %d; want 1", got)
	}
	if newer.Load() != 0 || !f.retained() {
		t.Fatalf("newer hold released while its journal read fails (%d); want it kept", newer.Load())
	}
	waitRetained(t, "a retried journal read", func() bool { return reads.Load() >= 3 })

	failing.Store(false)
	waitRetained(t, "the newer hold's release", func() bool { return newer.Load() == 1 })
	time.Sleep(200 * time.Millisecond)
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("releases of the replaced hold = %d; want 1, not one per retry", got)
	}
	if got := newer.Load(); got != 1 {
		t.Fatalf("releases of the newer hold = %d; want 1", got)
	}
}

// A barrier registered for the tenant over a store other than the
// migration's -- one with no journal of it -- does not release the hold
// when it initializes or unseals.
func TestTenantHostRegistry_RetainedHome_UnrelatedBarrierKeepsHold(t *testing.T) {
	ctx := context.Background()
	f := newHeldSwapFailure(t)
	if _, err := f.reg.RegisterTenant(ctx, "vt", seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "vt/root-key"}, seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenant over another backend: %v", err)
	}
	if err := f.reg.InitializeTenant(ctx, "vt", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if got := f.holder.released.Load(); got != 0 || !f.retained() {
		t.Fatalf("home releases under an unrelated barrier = %d; want the hold kept", got)
	}
}

// Release checks that race -- the unseal's own, a pending retry's and
// further concurrent ones -- release the hold exactly once.
func TestTenantHostRegistry_RetainedHome_ConcurrentChecksReleaseOnce(t *testing.T) {
	f := newHeldSwapFailure(t)
	f.reattach(t)
	var failing atomic.Bool
	failing.Store(true)
	reads := journalReads(t, &failing)
	f.unseal(t)
	if reads.Load() == 0 {
		t.Fatal("the recovered barrier's unseal read no journal")
	}

	failing.Store(false)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			f.hostReg.releaseRetainedHome(context.Background(), "vt")
		}()
	}
	close(start)
	wg.Wait()
	if got := f.holder.released.Load(); got != 1 {
		t.Fatalf("home releases after concurrent checks = %d; want exactly 1", got)
	}
	time.Sleep(200 * time.Millisecond)
	if got := f.holder.released.Load(); got != 1 || f.retained() {
		t.Fatalf("home releases after the pending retry = %d (retained %v); want exactly 1, released", got, f.retained())
	}
}
