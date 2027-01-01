// Copyright (c) 2026 Jeremy Hahn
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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// scriptedFollower is a recordingFollower whose record follows and passes
// fail with the errors queued for them, then succeed.
type scriptedFollower struct {
	*recordingFollower
	mu         sync.Mutex
	recordErrs []error
	passErrs   []error
}

func (f *scriptedFollower) FollowCatalogRecord(ctx context.Context, tenantID, name string) error {
	_ = f.recordingFollower.FollowCatalogRecord(ctx, tenantID, name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.recordErrs) == 0 {
		return nil
	}
	err := f.recordErrs[0]
	f.recordErrs = f.recordErrs[1:]
	return err
}

func (f *scriptedFollower) FollowCatalog(ctx context.Context) error {
	_ = f.recordingFollower.FollowCatalog(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.passErrs) == 0 {
		return nil
	}
	err := f.passErrs[0]
	f.passErrs = f.passErrs[1:]
	return err
}

// testWork returns a nodeWork stopped, and waited for, when the test ends:
// a watch left running would read the backoff the next test sets.
func testWork(t *testing.T) *nodeWork {
	t.Helper()
	w := &nodeWork{}
	t.Cleanup(w.stop)
	return w
}

// runConsumer runs consumeCatalogRecords on w until the test ends.
func runConsumer(t *testing.T, w *chanWatcher, f catalogFollower, resync <-chan struct{}, passFailed bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumeCatalogRecords(ctx, w, f, resync, passFailed, slog.New(slog.DiscardHandler))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// quiet fails the test if ch delivers anything within d.
func quiet[T any](t *testing.T, ch <-chan T, d time.Duration, what string) {
	t.Helper()
	select {
	case <-ch:
		t.Fatalf("%s, want none", what)
	case <-time.After(d):
	}
}

// A record follow that fails is retried, backing off, until it succeeds;
// then it is not followed again.
func TestConsumeCatalogRecords_RetriesAFailedFollow(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, 4*time.Millisecond)
	f := &scriptedFollower{recordingFollower: newRecordingFollower(),
		recordErrs: []error{errors.New("not yet"), errors.New("still not")}}
	w := newChanWatcher()
	runConsumer(t, w, f, nil, false)

	w.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	for i := 1; i <= 3; i++ {
		if rec := receive(t, f.records, "follow of acme/app"); rec != "acme/app" {
			t.Fatalf("follow %d was of %q, want acme/app", i, rec)
		}
	}
	quiet(t, f.records, 50*time.Millisecond, "a follow that succeeded was retried")
}

// A record the manager refuses is not retried: no follow of it can succeed.
func TestConsumeCatalogRecords_DoesNotRetryARefusedRecord(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, time.Millisecond)
	f := &scriptedFollower{recordingFollower: newRecordingFollower(),
		recordErrs: []error{&database.InvalidCatalogRecordError{TenantID: "acme", Name: "app", Reason: "test"}}}
	w := newChanWatcher()
	runConsumer(t, w, f, nil, false)

	w.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	receive(t, f.records, "the follow of acme/app")
	quiet(t, f.records, 50*time.Millisecond, "a refused record was retried")
}

// A pass that failed before the watch is retried until it succeeds.
func TestConsumeCatalogRecords_RetriesAFailedPass(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, 4*time.Millisecond)
	f := &scriptedFollower{recordingFollower: newRecordingFollower(),
		passErrs: []error{errors.New("catalog unreadable")}}
	runConsumer(t, newChanWatcher(), f, nil, true)

	receive(t, f.full, "the retry of the failed pass, which fails")
	receive(t, f.full, "the second retry, which succeeds")
	quiet(t, f.full, 50*time.Millisecond, "a pass ran after one succeeded")
}

// A signal on resync runs one full pass.
func TestConsumeCatalogRecords_ResyncRunsAPass(t *testing.T) {
	f := &scriptedFollower{recordingFollower: newRecordingFollower()}
	resync := make(chan struct{}, 1)
	runConsumer(t, newChanWatcher(), f, resync, false)

	resync <- struct{}{}
	receive(t, f.full, "the pass the resync asked for")
	quiet(t, f.full, 50*time.Millisecond, "more than one pass ran for one resync")
}

// fakeResyncSource captures the poke the watch subscribes and whether it
// was unsubscribed.
type fakeResyncSource struct {
	pokes   chan func()
	stopped chan struct{}
}

func (s *fakeResyncSource) subscribe(poke func()) func() {
	s.pokes <- poke
	return func() { close(s.stopped) }
}

// A resync source is subscribed while the watch runs: its signal runs a full
// pass, and it is unsubscribed when the watch stops.
func TestWatchDatabaseCatalog_ResyncSourceRunsAPass(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	src := &fakeResyncSource{pokes: make(chan func(), 1), stopped: make(chan struct{})}
	f := newRecordingFollower()
	ws := &queueWatchService{watchers: []*chanWatcher{newChanWatcher()}}
	if err := watchDatabaseCatalog(ctx, testWork(t), ws, f, slog.New(slog.DiscardHandler), src.subscribe); err != nil {
		t.Fatalf("watchDatabaseCatalog: %v", err)
	}
	poke := receive(t, src.pokes, "the source's subscription")
	receive(t, f.full, "the first pass")
	poke()
	poke() // a second signal before the pass collapses into it, or runs one more
	receive(t, f.full, "the pass the source asked for")
	cancel()
	receive(t, src.stopped, "the source's unsubscription")
}

// fakeUnsealNotifier keeps the observers registered with it.
type fakeUnsealNotifier struct {
	mu  sync.Mutex
	fns []func(context.Context, string)
}

func (n *fakeUnsealNotifier) OnTenantUnsealed(fn func(context.Context, string)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fns = append(n.fns, fn)
}

func (n *fakeUnsealNotifier) unseal(tenantID string) {
	n.mu.Lock()
	fns := append([]func(context.Context, string){}, n.fns...)
	n.mu.Unlock()
	for _, fn := range fns {
		fn(context.Background(), tenantID)
	}
}

// A tenant unseal asks for a pass until the source is stopped.
func TestTenantUnsealedSource_PokesUntilStopped(t *testing.T) {
	n := &fakeUnsealNotifier{}
	pokes := 0
	stop := tenantUnsealedSource(n)(func() { pokes++ })
	n.unseal("acme")
	if pokes != 1 {
		t.Fatalf("an unseal poked %d times, want 1", pokes)
	}
	stop()
	n.unseal("acme")
	if pokes != 1 {
		t.Fatalf("an unseal after stop poked; %d pokes in all, want 1", pokes)
	}
}

// The snapshot-recovery source subscribes to the store's recovery hook and
// returns its unsubscription (pkg/store tests the hook itself).
func TestSnapshotRecoveredSource_Unsubscribes(t *testing.T) {
	stop := snapshotRecoveredSource(func() {})
	if stop == nil {
		t.Fatal("snapshotRecoveredSource returned no stop")
	}
	stop()
}
