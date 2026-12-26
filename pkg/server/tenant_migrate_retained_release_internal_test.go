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
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
)

// The tests in this file drive the retained standalone-home hold of a
// migration that failed past its commit (retainHomeRelease,
// releaseRetainedHome, loadRetainedJournal, retryRetainedRelease) directly
// in package server, against a volume tenant whose registered barrier the
// test controls: an in-memory barrier swapped in over the tenant's data
// root, so the test decides whether it is sealed and what migration journal
// it carries.

// retainedFixture is a volume-pooled barrier registry with the volume
// tenants ids registered at their data roots, and a TenantHostRegistry over
// it.
type retainedFixture struct {
	reg   *seal.BarrierRegistry
	hosts *TenantHostRegistry
	roots map[string]string
}

func newRetainedFixture(t *testing.T, ids ...string) *retainedFixture {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	f := &retainedFixture{reg: reg, roots: make(map[string]string, len(ids))}
	for _, id := range ids {
		root, _ := registerVolumeTenant(t, reg, id)
		f.roots[id] = root
	}
	f.hosts = NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
	t.Cleanup(func() { _ = f.hosts.CloseAll() })
	return f
}

// installBarrier replaces id's registered barrier with an in-memory one
// (its volume data root follows it), initialized and so unsealed unless
// sealed is set, carrying a migration journal at phase when phase is not
// empty. It returns the installed tenant barrier.
func (f *retainedFixture) installBarrier(t *testing.T, id string, phase seal.MigrationPhase, sealed bool) *seal.TenantBarrier {
	t.Helper()
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	cfg := seal.BarrierConfig{RootKeyPath: "tenant/" + id + "/root-key"}
	strat, err := seal.NewSoftwareStrategy(ctx, []byte("retained-release-"+id))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(volTestLogger(), mem, cfg, strat)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if !sealed {
		if err := b.Initialize(ctx, seal.Credentials{}); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
	}
	if phase != "" {
		blob, err := json.Marshal(seal.MigrationJournal{
			SourceStrategy: seal.StrategyNone,
			TargetStrategy: seal.StrategyPassphrase,
			Phase:          phase,
		})
		if err != nil {
			t.Fatalf("marshal journal: %v", err)
		}
		if err := mem.Put(ctx, cfg.RootKeyPath+".migration", blob); err != nil {
			t.Fatalf("write journal: %v", err)
		}
	}
	old, err := f.reg.GetTenant(id)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", id, err)
	}
	tb := seal.WrapTenantBarrier(id, b)
	if err := f.reg.ReplaceTenantBarrier(id, tb); err != nil {
		t.Fatalf("ReplaceTenantBarrier(%s): %v", id, err)
	}
	t.Cleanup(func() { _ = old.Close() })
	return tb
}

// releaseCounter is a retained hold's release func that counts its calls.
type releaseCounter struct{ n atomic.Int32 }

func (c *releaseCounter) release() { c.n.Add(1) }

func (c *releaseCounter) calls() int32 { return c.n.Load() }

// held reports whether id has a retained hold.
func (f *retainedFixture) held(id string) bool {
	_, ok := f.hosts.retainedHomes.Load(id)
	return ok
}

// waitRetained polls cond until it holds or the deadline passes.
func waitRetained(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// journalFaults installs a journal-read fault that fails each tenant's read
// while fail(tenantID, call) is true, counting every call per tenant.
type journalFaults struct {
	mu    sync.Mutex
	calls map[string]int
}

var errJournalRead = errors.New("journal read fault")

func installJournalFaults(t *testing.T, fail func(tenantID string, call int) bool) *journalFaults {
	t.Helper()
	j := &journalFaults{calls: map[string]int{}}
	restore := migratefault.SetJournalReadFault(func(tenantID string) error {
		j.mu.Lock()
		j.calls[tenantID]++
		n := j.calls[tenantID]
		j.mu.Unlock()
		if fail(tenantID, n) {
			return errJournalRead
		}
		return nil
	})
	t.Cleanup(restore)
	return j
}

func (j *journalFaults) count(tenantID string) int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.calls[tenantID]
}

// A recovery that already installed an unsealed barrier over the
// migration's store, with no journal left, releases the hold at once.
func TestRetainHomeRelease_ReleasesAtOnceUnderRecoveredBarrier(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	f.installBarrier(t, "vt", "", false)
	var rel releaseCounter
	f.hosts.retainHomeRelease("vt", nil, f.roots["vt"], rel.release)
	if got := rel.calls(); got != 1 {
		t.Fatalf("release calls = %d, want 1", got)
	}
	if f.held("vt") {
		t.Fatal("hold still retained after its release")
	}
}

// A second retained hold for a tenant releases the first one: only the
// latest migration's hold is outstanding.
func TestRetainHomeRelease_NewHoldReleasesThePrevious(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	tb := f.installBarrier(t, "vt", "", false)
	var first, second releaseCounter
	// Both holds name the registered barrier as their source, so neither is
	// released by its own check.
	f.hosts.retainHomeRelease("vt", tb.Barrier(), f.roots["vt"], first.release)
	if first.calls() != 0 || !f.held("vt") {
		t.Fatalf("first hold: release calls = %d, held = %v; want 0, true", first.calls(), f.held("vt"))
	}
	f.hosts.retainHomeRelease("vt", tb.Barrier(), f.roots["vt"], second.release)
	if got := first.calls(); got != 1 {
		t.Fatalf("first release calls = %d, want 1", got)
	}
	if got := second.calls(); got != 0 {
		t.Fatalf("second release calls = %d, want 0", got)
	}
	v, ok := f.hosts.retainedHomes.Load("vt")
	if !ok {
		t.Fatal("second hold not retained")
	}
	if h, _ := v.(*retainedHome); h == nil || h.source != tb.Barrier() {
		t.Fatalf("retained hold = %#v, want the second hold", v)
	}
}

// Each barrier that does not show the journal's recovery ran keeps the
// hold: a tenant with no barrier, a barrier over another store, the
// migration's source, a sealed barrier, and an unfinished journal.
func TestReleaseRetainedHome_KeepsTheHold(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, f *retainedFixture) (tenantID string, source *seal.StorageBarrier, dataRoot string)
	}{
		{"no barrier registered", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			return "ghost", nil, f.roots["vt"]
		}},
		{"barrier with no data root", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			if _, err := f.reg.RegisterTenantDefault("plain"); err != nil {
				t.Fatalf("RegisterTenantDefault: %v", err)
			}
			return "plain", nil, f.roots["vt"]
		}},
		{"barrier over another store", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			f.installBarrier(t, "vt", "", false)
			return "vt", nil, t.TempDir()
		}},
		{"the migration's source", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			tb := f.installBarrier(t, "vt", "", false)
			return "vt", tb.Barrier(), f.roots["vt"]
		}},
		{"sealed barrier", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			f.installBarrier(t, "vt", "", true)
			return "vt", nil, f.roots["vt"]
		}},
		{"unfinished journal", func(t *testing.T, f *retainedFixture) (string, *seal.StorageBarrier, string) {
			f.installBarrier(t, "vt", seal.PhaseCommitting, false)
			return "vt", nil, f.roots["vt"]
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRetainedFixture(t, "vt")
			id, source, root := tc.setup(t, f)
			var rel releaseCounter
			f.hosts.retainHomeRelease(id, source, root, rel.release)
			// A later check, as an unseal would run it, keeps it too.
			f.hosts.releaseRetainedHome(context.Background(), id)
			if got := rel.calls(); got != 0 {
				t.Fatalf("release calls = %d, want 0", got)
			}
			if !f.held(id) {
				t.Fatal("hold dropped")
			}
		})
	}
}

// A barrier whose journal reached an end state ran the recovery: the hold
// is released.
func TestReleaseRetainedHome_TerminalJournalReleases(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	f.installBarrier(t, "vt", seal.PhaseComplete, false)
	var rel releaseCounter
	f.hosts.retainHomeRelease("vt", nil, f.roots["vt"], rel.release)
	if got := rel.calls(); got != 1 {
		t.Fatalf("release calls = %d, want 1", got)
	}
	if f.held("vt") {
		t.Fatal("hold still retained after a terminal journal")
	}
}

// The hold kept under a sealed barrier is released when that barrier is
// unsealed, through the observer the first retained hold registered.
func TestReleaseRetainedHome_ReleasedOnUnseal(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	tb := f.installBarrier(t, "vt", "", true)
	var rel releaseCounter
	f.hosts.retainHomeRelease("vt", nil, f.roots["vt"], rel.release)
	if rel.calls() != 0 || !f.held("vt") {
		t.Fatalf("under a sealed barrier: release calls = %d, held = %v; want 0, true", rel.calls(), f.held("vt"))
	}
	if err := tb.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	waitRetained(t, "the release on unseal", func() bool { return rel.calls() == 1 })
	if f.held("vt") {
		t.Fatal("hold still retained after the unseal")
	}
}

// Checks for a tenant with no hold, or with a value that is not a hold,
// do nothing.
func TestReleaseRetainedHome_NoHold(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	f.installBarrier(t, "vt", "", false)
	f.hosts.releaseRetainedHome(context.Background(), "vt")
	if f.held("vt") {
		t.Fatal("a check with no hold retained one")
	}
	f.hosts.retainedHomes.Store("vt", "not a hold")
	f.hosts.releaseRetainedHome(context.Background(), "vt")
	if v, _ := f.hosts.retainedHomes.Load("vt"); v != "not a hold" {
		t.Fatalf("retained value = %#v, want it untouched", v)
	}
}

// A journal read that fails keeps the hold and is retried; the retry that
// reads the journal releases the hold and resets the retry count.
func TestReleaseRetainedHome_JournalReadFaultIsRetried(t *testing.T) {
	f := newRetainedFixture(t, "vt")
	f.installBarrier(t, "vt", "", false)
	faults := installJournalFaults(t, func(_ string, call int) bool { return call <= 2 })
	var rel releaseCounter
	f.hosts.retainHomeRelease("vt", nil, f.roots["vt"], rel.release)
	v, ok := f.hosts.retainedHomes.Load("vt")
	if !ok {
		t.Fatal("hold dropped by a failed journal read")
	}
	h := v.(*retainedHome)
	if got := rel.calls(); got != 0 {
		t.Fatalf("release calls after the failed read = %d, want 0", got)
	}
	if got := h.retries.Load(); got != 1 {
		t.Fatalf("retries after the failed read = %d, want 1", got)
	}
	waitRetained(t, "the retried release", func() bool { return rel.calls() == 1 })
	if got := faults.count("vt"); got != 3 {
		t.Fatalf("journal reads = %d, want 3 (two failed, one read)", got)
	}
	if got := h.retries.Load(); got != 0 {
		t.Fatalf("retries after the read = %d, want 0", got)
	}
	if f.held("vt") {
		t.Fatal("hold still retained after the retried release")
	}
}

// A retry whose hold or barrier is no longer current does not read the
// journal again: the newer hold or barrier is checked by its own
// retainHomeRelease or unseal. A sentinel retry of another tenant, due
// after them, shows they ran.
func TestRetryRetainedRelease_StaleHoldOrBarrierStops(t *testing.T) {
	f := newRetainedFixture(t, "vt", "sentinel")
	vt := f.installBarrier(t, "vt", "", false)
	sentinel := f.installBarrier(t, "sentinel", "", false)
	faults := installJournalFaults(t, func(string, int) bool { return true })

	other := f.installBarrier(t, "vt", "", false) // vt's barrier is now other
	cases := []struct {
		tenantID string
		b        *seal.StorageBarrier
		current  bool // the hold is stored as the tenant's retained hold
	}{
		{"vt", other.Barrier(), false}, // a newer hold replaced it
		{"vt", vt.Barrier(), true},     // the barrier changed
		{"ghost", vt.Barrier(), true},  // the tenant has no barrier
	}
	for _, tc := range cases {
		h := &retainedHome{dataRoot: f.roots["vt"], release: func() { t.Error("stale retry released a hold") }}
		if tc.current {
			f.hosts.retainedHomes.Store(tc.tenantID, h)
		}
		f.hosts.retryRetainedRelease(tc.tenantID, h, tc.b) // due in 50ms
		if got := h.retries.Load(); got != 1 {
			t.Fatalf("%s retries = %d, want 1", tc.tenantID, got)
		}
	}

	sh := &retainedHome{dataRoot: f.roots["sentinel"], release: func() {}}
	sh.retries.Store(3) // fourth retry: due in 400ms
	f.hosts.retainedHomes.Store("sentinel", sh)
	f.hosts.retryRetainedRelease("sentinel", sh, sentinel.Barrier())
	waitRetained(t, "the sentinel retry", func() bool { return sh.retries.Load() == 5 })
	f.hosts.retainedHomes.Delete("sentinel") // its next retry stops at the stale check

	if got := faults.count("vt") + faults.count("ghost"); got != 0 {
		t.Fatalf("stale retries read the journal %d times, want 0", got)
	}
	if got := faults.count("sentinel"); got != 1 {
		t.Fatalf("sentinel journal reads = %d, want 1", got)
	}
}
