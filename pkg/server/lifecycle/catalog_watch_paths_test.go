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

package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// logRecords is a slog handler that keeps every record it is handed.
type logRecords struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *logRecords) Enabled(context.Context, slog.Level) bool { return true }

func (h *logRecords) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *logRecords) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logRecords) WithGroup(string) slog.Handler      { return h }

// messages returns the messages logged so far.
func (h *logRecords) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.records))
	for _, r := range h.records {
		out = append(out, r.Message)
	}
	return out
}

// durations returns the value of attribute key in each record carrying it.
func (h *logRecords) durations(key string) []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []time.Duration
	for _, r := range h.records {
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == key {
				out = append(out, a.Value.Duration())
			}
			return true
		})
	}
	return out
}

// failingFollower is a recordingFollower whose full pass fails with fullE.
type failingFollower struct {
	*recordingFollower
	fullE error
}

func (f *failingFollower) FollowCatalog(ctx context.Context) error {
	_ = f.recordingFollower.FollowCatalog(ctx)
	return f.fullE
}

// erringRecordFollower fails FollowCatalogRecord for the names in fail.
type erringRecordFollower struct {
	*recordingFollower
	fail map[string]error
}

func (f *erringRecordFollower) FollowCatalogRecord(ctx context.Context, tenantID, name string) error {
	_ = f.recordingFollower.FollowCatalogRecord(ctx, tenantID, name)
	return f.fail[tenantID+"/"+name]
}

// failingWatchService fails every WatchPrefix with err until it has failed
// fails times, then opens w. A non-nil onFail runs before each failure.
type failingWatchService struct {
	mu     sync.Mutex
	fails  int
	err    error
	w      watch.Watcher
	onFail func()
	calls  int
}

func (s *failingWatchService) WatchPrefix(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.calls <= s.fails {
		if s.onFail != nil {
			s.onFail()
		}
		return nil, s.err
	}
	return s.w, nil
}

// setCatalogBackoff shrinks the re-establish backoff and its cap for one test.
func setCatalogBackoff(t *testing.T, backoff, ceiling time.Duration) {
	t.Helper()
	b, c := catalogWatchBackoff, catalogWatchBackoffCap
	catalogWatchBackoff, catalogWatchBackoffCap = backoff, ceiling
	t.Cleanup(func() { catalogWatchBackoff, catalogWatchBackoffCap = b, c })
}

func TestCatalogWatchError_DescribesAndUnwraps(t *testing.T) {
	cause := errors.New("no hub")
	err := error(&CatalogWatchError{Err: cause})
	if got, want := err.Error(), "lifecycle: watch database catalog: no hub"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, cause) {
		t.Fatal("errors.Is does not reach the watch service's error")
	}
}

func TestStartCatalogWatch_NothingToWatch(t *testing.T) {
	for name, n := range map[string]*Node{
		"nil node":            nil,
		"no watch service":    {},
		"no database manager": {Watch: nodeWatches{q: &queueWatchService{}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := StartCatalogWatch(context.Background(), n); err != nil {
				t.Fatalf("StartCatalogWatch = %v, want nil", err)
			}
		})
	}
}

// A watch opened after the node stopped is closed again, and no pass runs.
func TestWatchDatabaseCatalog_StartsNothingOnceTheNodeStopped(t *testing.T) {
	work := &nodeWork{}
	work.stop()
	w := &closeRecordingWatcher{chanWatcher: newChanWatcher(), closed: make(chan struct{})}
	f := newRecordingFollower()
	if err := watchDatabaseCatalog(context.Background(), work, &recordedWatchService{w: w}, f, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("watchDatabaseCatalog: %v", err)
	}
	select {
	case <-w.closed:
	default:
		t.Fatal("the watch opened after the node stopped was left open")
	}
	if len(f.full) != 0 {
		t.Fatal("a catalog pass ran after the node stopped")
	}
}

// A failed full pass is logged; the watch still runs.
func TestFollowUnwatched_FailedPassIsLogged(t *testing.T) {
	logs := &logRecords{}
	f := &failingFollower{recordingFollower: newRecordingFollower(), fullE: errors.New("catalog unreadable")}
	followUnwatched(context.Background(), f, slog.New(logs))
	receive(t, f.full, "the full pass")
	if msgs := logs.messages(); len(msgs) != 1 {
		t.Fatalf("logged %q, want one warning", msgs)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w := newChanWatcher()
	ff := &failingFollower{recordingFollower: newRecordingFollower(), fullE: errors.New("catalog unreadable")}
	ws := &queueWatchService{watchers: []*chanWatcher{w}}
	if err := watchDatabaseCatalog(ctx, testWork(t), ws, ff, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("watchDatabaseCatalog: %v", err)
	}
	receive(t, ff.full, "the failed full pass")
	w.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	if rec := receive(t, ff.records, "acme/app after the failed pass"); rec != "acme/app" {
		t.Fatalf("followed %q, want acme/app", rec)
	}
}

// Every event that names no database is skipped; a follow that fails is
// logged and the next record is still followed; a closed channel ends the
// consumer and closes the watch.
func TestConsumeCatalogRecords_SkipsAndContinues(t *testing.T) {
	logs := &logRecords{}
	w := &closeRecordingWatcher{chanWatcher: newChanWatcher(), closed: make(chan struct{})}
	f := &erringRecordFollower{recordingFollower: newRecordingFollower(), fail: map[string]error{"acme/app": errors.New("not yet")}}
	w.events <- watch.WatchResponse{Events: []*watch.Event{
		nil,
		{Type: watch.EventPut},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte("other/acme/app")}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "acme")}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "/app")}},
		{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(database.CatalogKeyPrefix + "acme/")}},
	}}
	w.events <- putEvent(database.CatalogKeyPrefix + "acme/app")
	w.events <- putEvent(database.CatalogKeyPrefix + "globex/orders")
	w.end()

	consumeCatalogRecords(context.Background(), w, f, nil, false, slog.New(logs))

	if rec := receive(t, f.records, "acme/app"); rec != "acme/app" {
		t.Fatalf("followed %q first, want acme/app", rec)
	}
	if rec := receive(t, f.records, "globex/orders"); rec != "globex/orders" {
		t.Fatalf("followed %q second, want globex/orders", rec)
	}
	if len(f.records) != 0 {
		t.Fatalf("followed %d more records, want none", len(f.records))
	}
	if msgs := logs.messages(); len(msgs) != 1 {
		t.Fatalf("logged %q, want one warning for the failed follow", msgs)
	}
	select {
	case <-w.closed:
	default:
		t.Fatal("the consumer returned without closing the watch")
	}
}

// A canceled context ends the consumer and closes the watch.
func TestConsumeCatalogRecords_StopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := &closeRecordingWatcher{chanWatcher: newChanWatcher(), closed: make(chan struct{})}
	consumeCatalogRecords(ctx, w, newRecordingFollower(), nil, false, slog.New(slog.DiscardHandler))
	select {
	case <-w.closed:
	default:
		t.Fatal("the consumer returned without closing the watch")
	}
}

func TestCatalogRecordName(t *testing.T) {
	for _, key := range []string{
		"other/acme/app",
		database.CatalogKeyPrefix,
		database.CatalogKeyPrefix + "acme",
		database.CatalogKeyPrefix + "/app",
		database.CatalogKeyPrefix + "acme/",
		database.CatalogKeyPrefix + "acme/../x",
		database.CatalogKeyPrefix + "acme/a/b",
		database.CatalogKeyPrefix + "acme/..",
		database.CatalogKeyPrefix + "../app",
	} {
		if tenantID, name, ok := catalogRecordName(key); ok {
			t.Errorf("catalogRecordName(%q) = %q, %q, true; want false", key, tenantID, name)
		}
	}
	tenantID, name, ok := catalogRecordName(database.CatalogKeyPrefix + "acme/app")
	if !ok || tenantID != "acme" || name != "app" {
		t.Fatalf("catalogRecordName = %q, %q, %v; want acme, app, true", tenantID, name, ok)
	}
}

// A context that ends during the wait gives up without opening a watch.
func TestReestablishCatalogWatch_StopsWhileWaiting(t *testing.T) {
	setCatalogBackoff(t, time.Hour, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	ws := &queueWatchService{}
	done := make(chan bool, 1)
	go func() {
		_, ok := reestablishCatalogWatch(ctx, ws, slog.New(slog.DiscardHandler))
		done <- ok
	}()
	cancel()
	if ok := receive(t, done, "reestablish to give up"); ok {
		t.Fatal("reestablish reported a watch after its context ended")
	}
	if len(ws.prefixes) != 0 {
		t.Fatalf("watched %v while waiting, want nothing", ws.prefixes)
	}
}

// An open that fails because the context ended gives up rather than retrying.
func TestReestablishCatalogWatch_FailureAfterCancelGivesUp(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs := &logRecords{}
	ws := &failingWatchService{fails: 1, err: context.Canceled, onFail: cancel}
	if _, ok := reestablishCatalogWatch(ctx, ws, slog.New(logs)); ok {
		t.Fatal("reestablish reported a watch after its context ended")
	}
	if ws.calls != 1 {
		t.Fatalf("WatchPrefix called %d times, want 1", ws.calls)
	}
	if msgs := logs.messages(); len(msgs) != 0 {
		t.Fatalf("logged %q, want nothing once the context ended", msgs)
	}
}

// Each failed attempt doubles the wait, up to the cap.
func TestReestablishCatalogWatch_BackoffDoublesToCap(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, 4*time.Millisecond)
	logs := &logRecords{}
	w := newChanWatcher()
	ws := &failingWatchService{fails: 4, err: errors.New("hub not ready"), w: w}
	got, ok := reestablishCatalogWatch(context.Background(), ws, slog.New(logs))
	if !ok || got != w {
		t.Fatalf("reestablish = %v, %v; want the opened watch", got, ok)
	}
	want := []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond, 4 * time.Millisecond}
	backoffs := logs.durations("backoff")
	if len(backoffs) != len(want) {
		t.Fatalf("logged backoffs %v, want %v", backoffs, want)
	}
	for i := range want {
		if backoffs[i] != want[i] {
			t.Fatalf("logged backoffs %v, want %v", backoffs, want)
		}
	}
}

// Supervision ends when the watch closes and re-establishing it gives up.
func TestSuperviseCatalogWatch_ReturnsWhenReestablishGivesUp(t *testing.T) {
	setCatalogBackoff(t, time.Millisecond, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	first := newChanWatcher()
	first.end()
	ws := &failingWatchService{fails: 1, err: context.Canceled, onFail: cancel}
	f := newRecordingFollower()
	done := make(chan struct{})
	go func() {
		defer close(done)
		superviseCatalogWatch(ctx, ws, f, first, nil, slog.New(slog.DiscardHandler))
	}()
	receive(t, done, "supervision to return")
	receive(t, f.full, "the full pass before the first watch")
	if len(f.full) != 0 {
		t.Fatal("a second full pass ran though no watch was re-established")
	}
}
