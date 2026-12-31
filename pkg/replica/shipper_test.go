// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package replica

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// memSource is a source database: a revisioned key space whose every change
// is kept for replay and notified to a real watch hub, as a store's state
// machine does.
type memSource struct {
	hub *watch.Hub

	writeMu sync.Mutex // serialises a write with its notify, in revision order

	mu        sync.Mutex
	rev       int64
	compacted int64
	log       []watch.Event
	state     map[string][]byte
}

func newMemSource(opts ...watch.HubOption) *memSource {
	s := &memSource{hub: watch.NewHub(opts...), state: map[string][]byte{}}
	s.hub.SetHistory(s)
	return s
}

func (s *memSource) CurrentRevision() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rev
}

func (s *memSource) CompactedRevision(_, _ []byte) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.compacted
}

func (s *memSource) Replay(startRev, endRev int64, keyMatch func([]byte) bool, _ bool, fn func(*watch.Event) bool) error {
	s.mu.Lock()
	events := append([]watch.Event(nil), s.log...)
	s.mu.Unlock()
	for i := range events {
		ev := events[i]
		r := ev.Kv.ModRevision
		if r < startRev || r > endRev || !keyMatch(ev.Kv.Key) {
			continue
		}
		if !fn(&ev) {
			return nil
		}
	}
	return nil
}

// op is one key change of a revision; a nil value deletes.
type op struct {
	key   string
	value []byte
}

// commit applies ops as one revision and notifies the hub.
func (s *memSource) commit(ops ...op) int64 { return s.commitThen(nil, ops...) }

// commitThen is commit calling afterFirst, if not nil, once the hub has been
// told of the first change and before it is told of the next.
func (s *memSource) commitThen(afterFirst func(), ops ...op) int64 {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	s.rev++
	rev := s.rev
	var notes []watch.Event
	for _, o := range ops {
		kvv := &kv.KeyValue{Key: []byte(o.key), Value: o.value, ModRevision: rev}
		ev := watch.Event{Type: watch.EventPut, Kv: kvv}
		if o.value == nil {
			ev.Type = watch.EventDelete
			delete(s.state, o.key)
		} else {
			s.state[o.key] = o.value
		}
		s.log = append(s.log, ev)
		notes = append(notes, ev)
	}
	s.mu.Unlock()
	for i, ev := range notes {
		if ev.Type == watch.EventDelete {
			s.hub.NotifyDelete(ev.Kv.Key, ev.Kv, nil)
		} else {
			s.hub.NotifyPut(ev.Kv.Key, ev.Kv, nil)
		}
		if i == 0 && afterFirst != nil {
			afterFirst()
		}
	}
	return rev
}

func (s *memSource) put(key, value string) int64 { return s.commit(op{key, []byte(value)}) }

func (s *memSource) compact(rev int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compacted = rev
}

func (s *memSource) snapshot(prefix string) map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for k, v := range s.state {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			out[k] = string(v)
		}
	}
	return out
}

// recordingSource records the start revision of every stream it opens.
type recordingSource struct {
	HubSource
	mu     sync.Mutex
	starts []int64
}

func (r *recordingSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	r.mu.Lock()
	r.starts = append(r.starts, startRev)
	r.mu.Unlock()
	return r.HubSource.WatchFrom(ctx, startRev)
}

func (r *recordingSource) lastStart() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.starts) == 0 {
		return 0
	}
	return r.starts[len(r.starts)-1]
}

const srcPrefix = "/db/t1/"

func replicaSnapshot(t *testing.T, store kvstore.KVStore) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := store.Scan(context.Background(), srcPrefix, func(k string, v []byte) error {
		out[k] = string(v)
		return nil
	})
	if err != nil {
		t.Fatalf("scan replica: %v", err)
	}
	return out
}

func equalMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// startShipper runs a shipper in the background; the returned stop cancels
// it and returns Run's error.
func startShipper(t *testing.T, cfg Config) (*Shipper, func() error) {
	t.Helper()
	sh, err := NewShipper(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewShipper: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sh.Run(ctx) }()
	return sh, func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(progressWait):
			t.Fatal("shipper did not stop")
			return nil
		}
	}
}

// progressWait limits a wait for something that must happen. It is spent in
// full only when the test fails, so it is long enough for a loaded machine. A
// test that measures a bound passes the bound itself, and one that shows
// something does not happen keeps a short limit of its own.
const progressWait = 30 * time.Second

func waitFor(t *testing.T, sh *Shipper, within time.Duration, what string, cond func() bool) {
	t.Helper()
	if err := waitUntil(sh, within, what, cond); err != nil {
		t.Fatal(err)
	}
}

// waitUntil polls cond until it holds. Its error says how far sh got (nil: the
// wait involves no shipper) and how often cond was polled: far fewer polls
// than within/5ms means the test process itself was starved of CPU.
func waitUntil(sh *Shipper, within time.Duration, what string, cond func() bool) error {
	deadline := time.Now().Add(within)
	polls := 0
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		polls++
		time.Sleep(5 * time.Millisecond)
	}
	if sh == nil {
		return fmt.Errorf("%s: not within %v (%d polls)", what, within, polls)
	}
	return fmt.Errorf("%s: not within %v (%d polls); shipper status %+v", what, within, polls, sh.Status())
}

// A wait that times out reports the shipper's status, so a failure tells a
// stalled or ended stream from a slow one.
func TestWaitTimeoutReportsShipperStatus(t *testing.T) {
	src := newMemSource()
	fs := &failingSource{HubSource: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}}
	sh, stop := startShipper(t, Config{Source: fs, Store: kvstore.NewMemoryKVStore(), SourcePrefix: srcPrefix, TargetPrefix: srcPrefix,
		PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond})
	defer func() { _ = stop() }()
	src.put(srcPrefix+"a", "1")
	src.put(srcPrefix+"b", "2")
	waitFor(t, sh, progressWait, "shipped", func() bool {
		st := sh.Status()
		return st.AppliedRevision == 2 && st.ResumeRevision >= 1 && st.Streaming
	})
	never := func() bool { return false }
	err := waitUntil(sh, 20*time.Millisecond, "never", never)
	if err == nil {
		t.Fatal("a wait on a false condition succeeded")
	}
	for _, want := range []string{"never: not within 20ms", "SourceRevision:2", "AppliedRevision:2", "ResumeRevision:", "Streaming:true", "LastError:"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("timeout error %q does not contain %q", err, want)
		}
	}

	down, err := NewShipper(context.Background(), Config{Source: &failingSource{HubSource: fs.HubSource, failing: true}, Store: kvstore.NewMemoryKVStore()})
	if err != nil {
		t.Fatal(err)
	}
	if err := down.stream(context.Background()); err == nil {
		t.Fatal("stream from an unreachable source succeeded")
	}
	err = waitUntil(down, 20*time.Millisecond, "never", never)
	for _, want := range []string{"SourceRevision:2", "AppliedRevision:0", "Streaming:false", "LastError:source unreachable"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("timeout error %v does not contain %q", err, want)
		}
	}
	if err := waitUntil(nil, time.Millisecond, "no shipper", never); err == nil {
		t.Error("a wait without a shipper on a false condition succeeded")
	}
}

// A shipped key that maps onto the replica's own state keyspace (its
// EpochKey, its PositionKey or a key under StateKeyPrefix) is skipped,
// Put or Delete, while the rest of its batch applies and the position moves.
func TestShipperNeverShipsIntoStateKeys(t *testing.T) {
	cases := []struct {
		name, targetPrefix, epochKey, posKey string
		wantRefused                          int64
	}{
		{"empty prefix default keys", "", "", "", 4},
		{"empty prefix custom keys", "", "/state/epoch", "/state/pos", 4},
		{"target prefix default keys", "/r/", "", "", 0},
		{"target prefix custom keys", "/r/", "/state/epoch", "/state/pos", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			src := newMemSource()
			store := kvstore.NewMemoryKVStore()
			cfg := Config{Source: HubSource{Hub: src.hub, History: src}, Store: store,
				TargetPrefix: tc.targetPrefix, EpochKey: tc.epochKey, PositionKey: tc.posKey,
				PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond}
			sh, stop := startShipper(t, cfg)
			defer func() { _ = stop() }()
			epochKey, posKey := tc.epochKey, tc.posKey
			if epochKey == "" {
				epochKey = DefaultEpochKey
			}
			if posKey == "" {
				posKey = DefaultPositionKey
			}
			other := StateKeyPrefix + "other"
			src.commit(op{epochKey, []byte("9")}, op{posKey, []byte("999")}, op{other, []byte("z")}, op{"/u/k", []byte("v")})
			src.commit(op{posKey, nil}, op{"/u/k2", []byte("v")})
			src.put("/u/k3", "v")
			waitFor(t, sh, progressWait, "user keys applied", func() bool {
				v, err := store.Get(ctx, tc.targetPrefix+"/u/k3")
				return err == nil && string(v) == "v" && sh.Status().AppliedRevision == 3
			})
			for _, k := range []string{tc.targetPrefix + "/u/k", tc.targetPrefix + "/u/k2"} {
				if v, err := store.Get(ctx, k); err != nil || string(v) != "v" {
					t.Fatalf("user key %q = %q, %v, want applied", k, v, err)
				}
			}
			if v, err := store.Get(ctx, epochKey); err != nil || v != nil {
				t.Fatalf("epoch key %q = %q, %v, want unwritten", epochKey, v, err)
			}
			if v, err := store.Get(ctx, other); err != nil || v != nil {
				t.Fatalf("state key %q = %q, %v, want unwritten", other, v, err)
			}
			if v, err := store.Get(ctx, posKey); err != nil || v == nil || string(v) == "999" {
				t.Fatalf("position key %q = %q, %v, want the shipper's own position", posKey, v, err)
			}
			st := sh.Status()
			if st.Promoted || st.RefusedKeys != tc.wantRefused {
				t.Fatalf("status = %+v, want unpromoted with %d refused keys", st, tc.wantRefused)
			}
			if tc.wantRefused > 0 && st.LastRefusedKey != posKey {
				t.Fatalf("last refused key = %q, want %q", st.LastRefusedKey, posKey)
			}
		})
	}
}

func TestShipperRefusesTargetPrefixInStateKeyspace(t *testing.T) {
	src := newMemSource()
	cfg := Config{Source: HubSource{Hub: src.hub, History: src}, Store: kvstore.NewMemoryKVStore(),
		TargetPrefix: StateKeyPrefix + "data/", EpochKey: "/state/epoch", PositionKey: "/state/pos"}
	if _, err := NewShipper(context.Background(), cfg); err == nil {
		t.Fatal("target prefix under StateKeyPrefix accepted")
	}
}

func TestShipperSourceWritesAppearAtReplicaWithinLag(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	maxLag := 2 * time.Second
	sh, stop := startShipper(t, Config{
		Source:       HubSource{Hub: src.hub, History: src, Prefix: srcPrefix},
		Store:        store,
		SourcePrefix: srcPrefix,
		TargetPrefix: srcPrefix,
		MaxLag:       maxLag,
		PollInterval: 10 * time.Millisecond,
	})
	defer func() { _ = stop() }()

	src.put("/other/x", "not shipped")
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("%sk%02d", srcPrefix, i)
		written := time.Now()
		src.put(key, fmt.Sprintf("v%d", i))
		waitFor(t, sh, maxLag, "write "+key+" at replica", func() bool {
			v, _ := store.Get(context.Background(), key)
			return string(v) == fmt.Sprintf("v%d", i)
		})
		if lag := time.Since(written); lag > maxLag {
			t.Fatalf("%s appeared after %v, bound %v", key, lag, maxLag)
		}
	}
	src.commit(op{srcPrefix + "k00", nil}, op{srcPrefix + "k01", []byte("again")})
	waitFor(t, sh, maxLag, "replica equals source", func() bool {
		return equalMaps(src.snapshot(srcPrefix), replicaSnapshot(t, store))
	})

	st := sh.Status()
	if st.AppliedRevision != src.CurrentRevision() || st.RevisionLag != 0 || st.OldestUnappliedAge != 0 || !st.WithinBound || !st.Streaming {
		t.Fatalf("caught-up status = %+v, source revision %d", st, src.CurrentRevision())
	}
	if v, _ := store.Get(context.Background(), "/other/x"); v != nil {
		t.Fatalf("key outside the source prefix shipped: %q", v)
	}
}

func TestShipperRestartResumesWithoutLossOrDuplication(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	rs := &recordingSource{HubSource: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}}
	cfg := Config{Source: rs, Store: store, SourcePrefix: srcPrefix, TargetPrefix: srcPrefix, PollInterval: 10 * time.Millisecond}

	sh, stop := startShipper(t, cfg)
	for i := 0; i < 10; i++ {
		src.put(fmt.Sprintf("%sa%d", srcPrefix, i), "1")
	}
	src.commit(op{srcPrefix + "t1", []byte("x")}, op{srcPrefix + "t2", []byte("y")})
	waitFor(t, sh, progressWait, "first batch", func() bool {
		return equalMaps(src.snapshot(srcPrefix), replicaSnapshot(t, store))
	})
	if err := stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run after cancel = %v", err)
	}
	if got := rs.lastStart(); got != 1 {
		t.Fatalf("first stream started at %d, want 1", got)
	}

	// Changes while the shipper is down: overwrites, deletes, a multi-key
	// revision.
	src.put(srcPrefix+"a0", "2")
	src.commit(op{srcPrefix + "a1", nil}, op{srcPrefix + "t1", nil}, op{srcPrefix + "b", []byte("new")})
	src.put(srcPrefix+"a2", "3")

	sh2, err := NewShipper(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewShipper after restart: %v", err)
	}
	resume := sh2.Status().ResumeRevision
	if resume < 10 {
		t.Fatalf("persisted position %d lost the first batch", resume)
	}
	sh2, stop2 := startShipper(t, cfg)
	defer func() { _ = stop2() }()
	waitFor(t, sh2, progressWait, "replica equals source after restart", func() bool {
		return equalMaps(src.snapshot(srcPrefix), replicaSnapshot(t, store))
	})
	if got := rs.lastStart(); got != resume+1 {
		t.Fatalf("restarted stream at %d, want position %d + 1", got, resume)
	}
}

// gatedHistory holds a replay open, after its last change, until the gate
// closes.
type gatedHistory struct {
	*memSource
	reached chan struct{} // closed when the first replay is held
	gate    chan struct{}
	once    sync.Once
}

func (g *gatedHistory) Replay(startRev, endRev int64, keyMatch func([]byte) bool, prev bool, fn func(*watch.Event) bool) error {
	err := g.memSource.Replay(startRev, endRev, keyMatch, prev, fn)
	g.once.Do(func() {
		close(g.reached)
		<-g.gate
	})
	return err
}

// endAtMarkSource ends its first stream once the stream has delivered an
// event at revision after, then a progress mark, and the reader has taken
// both.
type endAtMarkSource struct {
	*recordingSource
	after int64
	ended chan struct{} // closed when the first stream has ended
	next  chan struct{} // later streams open once it is closed
	once  sync.Once
}

func (e *endAtMarkSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	first := false
	e.once.Do(func() { first = true })
	if !first {
		select {
		case <-e.next:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return e.recordingSource.WatchFrom(ctx, startRev)
	}
	w, err := e.recordingSource.WatchFrom(ctx, startRev)
	if err != nil {
		return nil, err
	}
	out := make(chan watch.WatchResponse) // unbuffered: a sent response is taken
	go func() {
		defer close(e.ended)
		defer close(out)
		seen := false
		for resp := range w.Events() {
			select {
			case out <- resp:
			case <-ctx.Done():
				return
			}
			seen = seen || (len(resp.Events) > 0 && resp.Revision == e.after)
			if seen && resp.Progress {
				return
			}
		}
	}()
	return &cutWatcher{Watcher: w, events: out}, nil
}

// cutWatcher is a Watcher whose stream ends where its source cut it.
type cutWatcher struct {
	watch.Watcher
	events <-chan watch.WatchResponse
}

func (c *cutWatcher) Events() <-chan watch.WatchResponse { return c.events }

// TestShipperStreamEndsInsideATransactionAfterAMark: the replay's progress
// mark reaches the shipper between the two changes of a transaction and the
// stream ends there. The reopened stream ships the second change.
func TestShipperStreamEndsInsideATransactionAfterAMark(t *testing.T) {
	src := newMemSource()
	src.put(srcPrefix+"seed", "0")
	hist := &gatedHistory{memSource: src, reached: make(chan struct{}), gate: make(chan struct{})}
	src.hub.SetHistory(hist)
	es := &endAtMarkSource{
		recordingSource: &recordingSource{HubSource: HubSource{Hub: src.hub, History: hist, Prefix: srcPrefix}},
		after:           2,
		ended:           make(chan struct{}),
		next:            make(chan struct{}),
	}
	store := kvstore.NewMemoryKVStore()
	sh, stop := startShipper(t, Config{Source: es, Store: store, SourcePrefix: srcPrefix, TargetPrefix: srcPrefix,
		PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond})
	defer func() { _ = stop() }()

	// The transaction commits while the replay is held, and the hub is told
	// of its second change only after the stream has ended.
	<-hist.reached
	src.commitThen(func() {
		close(hist.gate)
		select {
		case <-es.ended:
		case <-time.After(5 * time.Second):
			t.Error("the first stream did not reach a progress mark after the transaction's first event")
		}
	}, op{srcPrefix + "a", []byte("1")}, op{srcPrefix + "b", []byte("2")})
	close(es.next)

	waitFor(t, sh, 2*time.Second, "both keys of the transaction in the replica", func() bool {
		return equalMaps(src.snapshot(srcPrefix), replicaSnapshot(t, store))
	})
	if got := es.lastStart(); got != 2 {
		t.Fatalf("reopened stream started at %d, want 2, the transaction's revision", got)
	}
}

func TestShipperReportsLagAndBound(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	var clockMu sync.Mutex
	now := time.Unix(1_000_000, 0)
	clock := func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return now }
	advance := func(d time.Duration) { clockMu.Lock(); now = now.Add(d); clockMu.Unlock() }
	cfg := Config{
		Source:       HubSource{Hub: src.hub, History: src, Prefix: srcPrefix},
		Store:        store,
		SourcePrefix: srcPrefix,
		TargetPrefix: srcPrefix,
		MaxLag:       time.Second,
		PollInterval: 10 * time.Millisecond,
		Now:          clock,
	}
	sh, err := NewShipper(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if st := sh.Status(); st.RevisionLag != 0 || st.OldestUnappliedAge != 0 || !st.WithinBound || st.Streaming {
		t.Fatalf("idle status = %+v", st)
	}

	src.put(srcPrefix+"a", "1")
	if st := sh.Status(); st.RevisionLag != 1 || st.OldestUnappliedAge != 0 {
		t.Fatalf("status after first write = %+v", st)
	}
	advance(700 * time.Millisecond)
	src.put(srcPrefix+"b", "1")
	src.put(srcPrefix+"c", "1")
	st := sh.Status()
	if st.SourceRevision != 3 || st.AppliedRevision != 0 || st.RevisionLag != 3 || st.OldestUnappliedAge != 700*time.Millisecond || !st.WithinBound {
		t.Fatalf("lagging status = %+v", st)
	}
	advance(400 * time.Millisecond)
	if st := sh.Status(); st.OldestUnappliedAge != 1100*time.Millisecond || st.WithinBound {
		t.Fatalf("over-bound status = %+v", st)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sh.Run(ctx) }()
	waitFor(t, sh, progressWait, "caught up", func() bool {
		st := sh.Status()
		return st.AppliedRevision == 3 && st.RevisionLag == 0 && st.OldestUnappliedAge == 0 && st.WithinBound
	})
	cancel()
	<-done
}

func TestReplicaRefusesClientWrites(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	sh, stop := startShipper(t, Config{
		Source:       HubSource{Hub: src.hub, History: src, Prefix: srcPrefix},
		Store:        store,
		SourcePrefix: srcPrefix,
		TargetPrefix: srcPrefix,
	})
	defer func() { _ = stop() }()
	src.put(srcPrefix+"k", "v")
	waitFor(t, sh, progressWait, "shipped", func() bool {
		v, _ := store.Get(context.Background(), srcPrefix+"k")
		return string(v) == "v"
	})

	var r kvstore.KVStore = NewReplica(store)
	ctx := context.Background()
	if err := r.Put(ctx, srcPrefix+"k", []byte("local")); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Put on replica = %v, want ErrReadOnlyReplica", err)
	}
	if err := r.Delete(ctx, srcPrefix+"k"); !errors.Is(err, ErrReadOnlyReplica) {
		t.Fatalf("Delete on replica = %v, want ErrReadOnlyReplica", err)
	}
	if v, err := r.Get(ctx, srcPrefix+"k"); err != nil || string(v) != "v" {
		t.Fatalf("Get on replica = %q, %v", v, err)
	}
}

func TestShipperCompactedPastPositionNeedsResync(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	src.put(srcPrefix+"a", "1")
	src.put(srcPrefix+"b", "1")
	src.compact(2)
	sh, err := NewShipper(context.Background(), Config{
		Source:       HubSource{Hub: src.hub, History: src, Prefix: srcPrefix},
		Store:        store,
		SourcePrefix: srcPrefix,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), progressWait)
	defer cancel()
	if err := sh.Run(ctx); !errors.Is(err, ErrResyncRequired) {
		t.Fatalf("Run = %v, want ErrResyncRequired", err)
	}
	if st := sh.Status(); st.LastError == "" || st.Streaming {
		t.Fatalf("status after resync refusal = %+v", st)
	}
}

func TestShipperConfigValidation(t *testing.T) {
	ctx := context.Background()
	src := newMemSource()
	hs := HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}
	if _, err := NewShipper(ctx, Config{Store: kvstore.NewMemoryKVStore()}); err == nil {
		t.Fatal("NewShipper without Source succeeded")
	}
	if _, err := NewShipper(ctx, Config{Source: hs, Store: kvstore.NewMemoryKVStore(), TargetPrefix: "\x00"}); err == nil {
		t.Fatal("NewShipper with position key under target prefix succeeded")
	}
	bad := kvstore.NewMemoryKVStore()
	_ = bad.Put(ctx, DefaultPositionKey, []byte("x"))
	if _, err := NewShipper(ctx, Config{Source: hs, Store: bad}); err == nil {
		t.Fatal("NewShipper with corrupt position succeeded")
	}
}

// faultyStore is a replica store whose reads or writes fail on demand.
type faultyStore struct {
	kvstore.KVStore
	mu         sync.Mutex
	getErr     error
	failPutKey func(string) bool
}

func (f *faultyStore) Get(ctx context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	err := f.getErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.KVStore.Get(ctx, key)
}

func (f *faultyStore) Put(ctx context.Context, key string, value []byte) error {
	f.mu.Lock()
	fail := f.failPutKey
	f.mu.Unlock()
	if fail != nil && fail(key) {
		return errors.New("disk full")
	}
	return f.KVStore.Put(ctx, key, value)
}

func (f *faultyStore) heal() {
	f.mu.Lock()
	f.failPutKey = nil
	f.mu.Unlock()
}

// failingSource refuses to open a stream until healed, counting attempts.
type failingSource struct {
	HubSource
	mu       sync.Mutex
	attempts int
	failing  bool
}

func (f *failingSource) WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error) {
	f.mu.Lock()
	f.attempts++
	failing := f.failing
	f.mu.Unlock()
	if failing {
		return nil, errors.New("source unreachable")
	}
	return f.HubSource.WatchFrom(ctx, startRev)
}

func (f *failingSource) state() (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts, f.failing
}

func TestShipperUnreadablePositionRefusesToStart(t *testing.T) {
	src := newMemSource()
	store := &faultyStore{KVStore: kvstore.NewMemoryKVStore(), getErr: errors.New("io error")}
	_, err := NewShipper(context.Background(), Config{Source: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}, Store: store})
	if err == nil || !errors.Is(err, store.getErr) {
		t.Fatalf("NewShipper with unreadable position = %v, want the read error", err)
	}
}

func TestShipperRetriesUnreachableSourceAndStopsOnCancel(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	fs := &failingSource{HubSource: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}, failing: true}
	sh, stop := startShipper(t, Config{Source: fs, Store: store, SourcePrefix: srcPrefix, TargetPrefix: srcPrefix,
		PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond})
	src.put(srcPrefix+"k", "v")
	waitFor(t, sh, progressWait, "retries and reported lag while the source is unreachable", func() bool {
		n, _ := fs.state()
		st := sh.Status()
		return n >= 3 && st.LastError != "" && !st.Streaming && st.RevisionLag == 1
	})
	fs.mu.Lock()
	fs.failing = false
	fs.mu.Unlock()
	waitFor(t, sh, progressWait, "shipped once the source is back", func() bool {
		v, _ := store.Get(context.Background(), srcPrefix+"k")
		return string(v) == "v"
	})
	if err := stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run after cancel = %v, want context.Canceled", err)
	}
}

func TestShipperReplicaWriteFailureIsReportedAndRetried(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(string) bool
		want string
	}{
		{"apply", func(k string) bool { return k != DefaultPositionKey }, "apply revision"},
		{"position", func(k string) bool { return k == DefaultPositionKey }, "persist position"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newMemSource()
			store := &faultyStore{KVStore: kvstore.NewMemoryKVStore(), failPutKey: tc.fail}
			src.put(srcPrefix+"a", "1")
			src.put(srcPrefix+"b", "2")
			sh, stop := startShipper(t, Config{Source: HubSource{Hub: src.hub, History: src, Prefix: srcPrefix}, Store: store,
				SourcePrefix: srcPrefix, TargetPrefix: srcPrefix, PollInterval: 5 * time.Millisecond, RetryInterval: 5 * time.Millisecond})
			waitFor(t, sh, progressWait, "write failure reported", func() bool {
				st := sh.Status()
				return len(st.LastError) > 0 && contains(st.LastError, tc.want) && st.ResumeRevision < 2
			})
			store.heal()
			waitFor(t, sh, progressWait, "replica equals source after the store recovers", func() bool {
				return equalMaps(src.snapshot(srcPrefix), replicaSnapshot(t, store)) && sh.Status().AppliedRevision == 2
			})
			if err := stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run after cancel = %v", err)
			}
		})
	}
}

func TestShipperShipsOnlyTheSourcePrefixAndMapsKeys(t *testing.T) {
	src := newMemSource()
	store := kvstore.NewMemoryKVStore()
	// The stream covers all of /db/; only /db/t1/ is shipped, under /r/.
	sh, stop := startShipper(t, Config{Source: HubSource{Hub: src.hub, History: src, Prefix: "/db/"}, Store: store,
		SourcePrefix: srcPrefix, TargetPrefix: "/r/", PollInterval: 5 * time.Millisecond})
	defer func() { _ = stop() }()
	src.put("/db/t2/x", "other tenant")
	src.commit(op{srcPrefix + "k", []byte("v")}, op{"/db/t2/y", []byte("other")})
	src.commit(op{srcPrefix + "k", nil}, op{srcPrefix + "j", []byte("w")})
	waitFor(t, sh, progressWait, "mapped key shipped", func() bool {
		v, _ := store.Get(context.Background(), "/r/j")
		return string(v) == "w"
	})
	got := map[string]string{}
	_ = store.Scan(context.Background(), "/", func(k string, v []byte) error { got[k] = string(v); return nil })
	if !equalMaps(got, map[string]string{"/r/j": "w"}) {
		t.Fatalf("replica keys = %v, want only /r/j", got)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
