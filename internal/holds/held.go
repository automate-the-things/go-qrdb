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

package holds

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const (
	// maxCachedTargets bounds the cache: a target with no hold is cached too,
	// and callers choose the targets they ask about.
	maxCachedTargets = 10_000

	// watchBackoff is the first wait before a closed watch is asked for again.
	// It doubles on each failure, up to watchBackoffCap.
	watchBackoff    = 2 * time.Second
	watchBackoffCap = time.Minute
)

// LocalReader reads this member's own copy of the system tenant's store,
// without a call to another member. service.KVServicer satisfies it.
//
// It has no scan: ScanStale leaves out a record it fails to read, and a hold
// left out reads as no hold.
type LocalReader interface {
	// GetStale returns the value of key, and an error when it is absent.
	GetStale(ctx context.Context, key string) ([]byte, error)
	// ListStale returns the keys that start with prefix.
	ListStale(ctx context.Context, prefix string) ([]string, error)
}

// WatchPrefixer watches the keys under a prefix as this member applies them.
// service.WatchServicer satisfies it.
type WatchPrefixer interface {
	WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error)
}

// View answers whether a target is held, and lists the holds that stand, from
// this member's own copy of the store.
//
// IsHeld is asked on hot paths, so its answers are cached while Follow runs.
// Outside that, each one is read from the local store.
type View struct {
	local LocalReader
	// after is time.After, replaced in tests.
	after func(time.Duration) <-chan time.Time

	mu sync.RWMutex
	// live is true while a watch reports every change to the records.
	live bool
	// generation counts the invalidations, so that an answer read before one
	// is not cached after it.
	generation uint64
	sources    map[targetKey][]string
}

type targetKey struct{ kind, target string }

// NewView returns a view of the holds that local reads.
func NewView(local LocalReader) (*View, error) {
	if local == nil {
		return nil, &StoreRequiredError{}
	}
	return &View{
		local:   local,
		after:   time.After,
		sources: make(map[targetKey][]string),
	}, nil
}

// IsHeld reports whether at least one hold on the target stands, and the
// source of each. A target with none is active. On an error it is not known
// whether the target is held, and the caller must not take it as active.
func (v *View) IsHeld(ctx context.Context, kind, target string) (held bool, sources []string, err error) {
	key := targetKey{kind: kind, target: target}
	v.mu.RLock()
	sources, cached := v.sources[key]
	generation := v.generation
	v.mu.RUnlock()
	if !cached {
		records, err := v.ByTarget(ctx, kind, target)
		if err != nil {
			return false, nil, err
		}
		for _, r := range records {
			sources = append(sources, r.Source)
		}
		v.remember(key, sources, generation)
	}
	return len(sources) > 0, slices.Clone(sources), nil
}

// ByTarget lists the holds that stand on one target, in key order.
func (v *View) ByTarget(ctx context.Context, kind, target string) ([]Record, error) {
	prefix, err := TargetPrefix(kind, target)
	if err != nil {
		return nil, err
	}
	return v.read(ctx, prefix, func(ID) bool { return true })
}

// BySource lists the holds one source has placed, on every target, in key
// order. It reads the key of every hold, so it is not for a hot path.
func (v *View) BySource(ctx context.Context, source string) ([]Record, error) {
	if err := checkField("source", source); err != nil {
		return nil, err
	}
	return v.read(ctx, KeyPrefix, func(id ID) bool { return id.Source == source })
}

// read returns the records under prefix whose key want accepts. A record that
// was lifted after its key was listed starts the read again: another source
// may have placed a hold in between, and leaving out the one without seeing
// the other would answer that a target held throughout is active.
func (v *View) read(ctx context.Context, prefix string, want func(ID) bool) ([]Record, error) {
	for {
		records, lifted, err := v.readOnce(ctx, prefix, want)
		if err != nil {
			return nil, err
		}
		if !lifted {
			return records, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, &StoreError{Op: "list", Key: prefix, Err: err}
		}
	}
}

func (v *View) readOnce(ctx context.Context, prefix string, want func(ID) bool) (records []Record, lifted bool, err error) {
	keys, err := v.list(ctx, prefix)
	if err != nil {
		return nil, false, err
	}
	for _, key := range keys {
		id, err := ParseKey(key)
		if err != nil {
			return nil, false, err
		}
		if !want(id) {
			continue
		}
		value, getErr := v.local.GetStale(ctx, key)
		if getErr != nil {
			// The key is listed again to tell a lifted hold from a failed
			// read, whatever error the reader reports absence with.
			now, err := v.list(ctx, key)
			if err != nil {
				return nil, false, err
			}
			if !slices.Contains(now, key) {
				return nil, true, nil
			}
			return nil, false, &StoreError{Op: "get", Key: key, Err: getErr}
		}
		r, err := Decode(key, value)
		if err != nil {
			return nil, false, err
		}
		records = append(records, r)
	}
	return records, false, nil
}

func (v *View) list(ctx context.Context, prefix string) ([]string, error) {
	keys, err := v.local.ListStale(ctx, prefix)
	if err != nil {
		return nil, &StoreError{Op: "list", Key: prefix, Err: err}
	}
	return slices.Sorted(slices.Values(keys)), nil
}

// remember caches the sources read for key at generation, unless a change may
// have been missed since.
func (v *View) remember(key targetKey, sources []string, generation uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.live || v.generation != generation {
		return
	}
	if len(v.sources) >= maxCachedTargets {
		clear(v.sources)
	}
	v.sources[key] = sources
}

// Follow starts the cache and keeps it in step with the store: a hold placed
// or lifted on any member drops its target's answer once this member has
// applied the write. It returns when the first watch stands; done closes once
// ctx has ended and the watch is closed. Call it once.
//
// A watch that closes is established again, as pkg/cert does for its own
// cache. Until it stands nothing is cached. onRecovered registers a function
// to run after a snapshot replaced this member's copy, which changes records
// with no watch event; store.OnSnapshotRecovered is one.
func (v *View) Follow(ctx context.Context, w WatchPrefixer, onRecovered func(func()) (stop func())) (done <-chan struct{}, err error) {
	watcher, err := w.WatchPrefix(ctx, KeyPrefix)
	if err != nil {
		return nil, &StoreError{Op: "watch", Key: KeyPrefix, Err: err}
	}
	stop := onRecovered(v.invalidateAll)
	v.setLive(true)
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		defer stop()
		for watcher != nil {
			v.consume(ctx, watcher)
			v.setLive(false)
			watcher = v.rewatch(ctx, w)
			if watcher != nil {
				v.setLive(true)
			}
		}
	}()
	return closed, nil
}

// consume drops the answers w reports a change to, until ctx or w ends.
func (v *View) consume(ctx context.Context, w watch.Watcher) {
	defer func() { _ = w.Close() }()
	for {
		select {
		case <-ctx.Done():
			return
		case resp, ok := <-w.Events():
			if !ok || resp.Canceled {
				return
			}
			for _, ev := range resp.Events {
				v.invalidate(ev)
			}
		}
	}
}

// rewatch asks w for a new watch until it gets one. It returns nil when ctx
// ends first.
func (v *View) rewatch(ctx context.Context, w WatchPrefixer) watch.Watcher {
	for backoff := watchBackoff; ctx.Err() == nil; backoff = min(2*backoff, watchBackoffCap) {
		slog.Warn("qrdb/holds: hold watch closed; will watch again", slog.Duration("after", backoff))
		select {
		case <-ctx.Done():
			return nil
		case <-v.after(backoff):
		}
		watcher, err := w.WatchPrefix(ctx, KeyPrefix)
		if err == nil {
			return watcher
		}
		slog.Warn("qrdb/holds: watching the holds failed", slog.Any("error", err))
	}
	return nil
}

// invalidate drops the answer for the target ev changed, or every answer when
// ev does not name one.
func (v *View) invalidate(ev *watch.Event) {
	if ev == nil || ev.Kv == nil {
		v.invalidateAll()
		return
	}
	id, err := ParseKey(string(ev.Kv.Key))
	if err != nil {
		v.invalidateAll()
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.generation++
	delete(v.sources, targetKey{kind: id.Kind, target: id.Target})
}

func (v *View) invalidateAll() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.generation++
	clear(v.sources)
}

// setLive starts or stops caching. Either way the cache starts empty.
func (v *View) setLive(live bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.live = live
	v.generation++
	clear(v.sources)
}
