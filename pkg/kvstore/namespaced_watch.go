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

package kvstore

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Compile-time interface checks: each watchable type keeps every capability
// of the namespaced type it is built on.
var (
	_ WatchableKVStore         = (*watchableNamespacedKVStore)(nil)
	_ WatchableKVStore         = (*watchableAtomicNamespacedKVStore)(nil)
	_ AtomicKVStore            = (*watchableAtomicNamespacedKVStore)(nil)
	_ WatchableKVStore         = (*watchableGuardedNamespacedKVStore)(nil)
	_ GuardedBatchKVStore      = (*watchableGuardedNamespacedKVStore)(nil)
	_ WatchableKVStore         = (*watchableGuardedAtomicNamespacedKVStore)(nil)
	_ AtomicKVStore            = (*watchableGuardedAtomicNamespacedKVStore)(nil)
	_ GuardedBatchKVStore      = (*watchableGuardedAtomicNamespacedKVStore)(nil)
	_ WatchableKVStore         = (*watchableMultiGuardedNamespacedKVStore)(nil)
	_ MultiGuardedBatchKVStore = (*watchableMultiGuardedNamespacedKVStore)(nil)
	_ WatchableKVStore         = (*watchableMultiGuardedAtomicNamespacedKVStore)(nil)
	_ AtomicKVStore            = (*watchableMultiGuardedAtomicNamespacedKVStore)(nil)
	_ MultiGuardedBatchKVStore = (*watchableMultiGuardedAtomicNamespacedKVStore)(nil)
)

// namespaceWatch is WatchPrefix confined to a namespace. It is embedded
// beside a namespaced store, not in one, so the method exists only on the
// types below, which NewNamespacedKVStore returns only over an inner store
// that can be watched.
type namespaceWatch struct {
	watchInner  WatchableKVStore
	watchPrefix string
}

// WatchPrefix watches the namespace's keys under prefix. The inner store is
// asked for the namespaced prefix only, so another namespace's change never
// reaches this watch, and every delivered key has the namespace stripped.
func (s *namespaceWatch) WatchPrefix(ctx context.Context, prefix string, startRevision int64) (watch.Watcher, error) {
	w, err := s.watchInner.WatchPrefix(ctx, s.watchPrefix+prefix, startRevision)
	if err != nil {
		return nil, err
	}
	return newNamespacedWatcher(ctx, w, s.watchPrefix), nil
}

// The watchable form of each namespaced store. They are separate types for
// the reason the namespaced stores are: an assertion made on what
// NewNamespacedKVStore returned must answer what the inner store can do.
type (
	watchableNamespacedKVStore struct {
		*namespacedKVStore
		*namespaceWatch
	}
	watchableAtomicNamespacedKVStore struct {
		*atomicNamespacedKVStore
		*namespaceWatch
	}
	watchableGuardedNamespacedKVStore struct {
		*guardedNamespacedKVStore
		*namespaceWatch
	}
	watchableGuardedAtomicNamespacedKVStore struct {
		*guardedAtomicNamespacedKVStore
		*namespaceWatch
	}
	watchableMultiGuardedNamespacedKVStore struct {
		*multiGuardedNamespacedKVStore
		*namespaceWatch
	}
	watchableMultiGuardedAtomicNamespacedKVStore struct {
		*multiGuardedAtomicNamespacedKVStore
		*namespaceWatch
	}
)

// watchableNamespaced adds WatchPrefix over inner to store, one of the types
// NewNamespacedKVStore builds. Any other type is returned as it is, without
// the capability.
func watchableNamespaced(store KVStore, inner WatchableKVStore, prefix string) KVStore {
	w := &namespaceWatch{watchInner: inner, watchPrefix: prefix}
	switch st := store.(type) {
	case *multiGuardedAtomicNamespacedKVStore:
		return &watchableMultiGuardedAtomicNamespacedKVStore{st, w}
	case *guardedAtomicNamespacedKVStore:
		return &watchableGuardedAtomicNamespacedKVStore{st, w}
	case *multiGuardedNamespacedKVStore:
		return &watchableMultiGuardedNamespacedKVStore{st, w}
	case *guardedNamespacedKVStore:
		return &watchableGuardedNamespacedKVStore{st, w}
	case *atomicNamespacedKVStore:
		return &watchableAtomicNamespacedKVStore{st, w}
	case *namespacedKVStore:
		return &watchableNamespacedKVStore{st, w}
	default:
		return store
	}
}

// namespacedWatcher is a watch on a namespace of a store: the inner watch
// with the namespace stripped from every key.
type namespacedWatcher struct {
	inner  watch.Watcher
	prefix string
	out    chan watch.WatchResponse

	// done is closed by the first Close, and releases pump from a send no
	// consumer will receive.
	done      chan struct{}
	closeOnce sync.Once

	// ended is set when the inner watch ended and neither the consumer's
	// context nor its Close asked for that.
	ended atomic.Bool
}

// Compile-time interface checks: the optional watcher capabilities are
// forwarded, availability included.
var (
	_ watch.Watcher                 = (*namespacedWatcher)(nil)
	_ watch.ProgressRequester       = (*namespacedWatcher)(nil)
	_ watch.ProgressAnswerer        = (*namespacedWatcher)(nil)
	_ watch.CreatedRevisionReporter = (*namespacedWatcher)(nil)
)

// newNamespacedWatcher starts forwarding inner, a watch opened with ctx on
// keys that all start with prefix.
func newNamespacedWatcher(ctx context.Context, inner watch.Watcher, prefix string) *namespacedWatcher {
	w := &namespacedWatcher{
		inner:  inner,
		prefix: prefix,
		out:    make(chan watch.WatchResponse),
		done:   make(chan struct{}),
	}
	go w.pump(ctx)
	return w
}

// pump forwards the inner watch's responses until the inner watch ends, ctx
// is done or the consumer closes the watch. Every channel operation selects
// on both of the consumer's ways to leave, so a watch abandoned with a
// delivery pending parks no goroutine.
func (w *namespacedWatcher) pump(ctx context.Context) {
	defer close(w.out)
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.done:
			return
		case resp, ok := <-w.inner.Events():
			if !ok {
				w.noteEnd(ctx)
				return
			}
			resp.Events = w.strip(resp.Events)
			select {
			case w.out <- resp:
			case <-ctx.Done():
				return
			case <-w.done:
				return
			}
		}
	}
}

// noteEnd records that the inner watch ended by itself. Cancelling ctx and
// closing the watch both close the inner channel too, so an end that finds
// either done is the consumer's.
func (w *namespacedWatcher) noteEnd(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-w.done:
	default:
		w.ended.Store(true)
	}
}

// strip returns events with the namespace removed from their keys. The events
// are copied: every watcher of a change is handed the same ones.
func (w *namespacedWatcher) strip(events []*watch.Event) []*watch.Event {
	if events == nil {
		return nil
	}
	out := make([]*watch.Event, len(events))
	for i, ev := range events {
		if ev == nil {
			continue
		}
		cp := *ev
		cp.Kv = w.stripKey(ev.Kv)
		cp.PrevKv = w.stripKey(ev.PrevKv)
		out[i] = &cp
	}
	return out
}

// stripKey returns a copy of pair with the namespace removed from its key.
func (w *namespacedWatcher) stripKey(pair *kv.KeyValue) *kv.KeyValue {
	if pair == nil {
		return nil
	}
	cp := *pair
	cp.Key = bytes.TrimPrefix(pair.Key, []byte(w.prefix))
	return &cp
}

// Events implements watch.Watcher.
func (w *namespacedWatcher) Events() <-chan watch.WatchResponse { return w.out }

// WatchID implements watch.Watcher.
func (w *namespacedWatcher) WatchID() int64 { return w.inner.WatchID() }

// Close implements watch.Watcher: the inner watch is closed, and out follows
// without the consumer having to receive what was still pending.
func (w *namespacedWatcher) Close() error {
	w.closeOnce.Do(func() { close(w.done) })
	return w.inner.Close()
}

// Err implements watch.Watcher. An inner watch that ended by itself and gave
// no reason had its stream closed beneath it, and that is reported: a
// consumer must be able to tell it from the end it asked for.
func (w *namespacedWatcher) Err() error {
	if err := w.inner.Err(); err != nil {
		return err
	}
	if w.ended.Load() {
		return &watch.HubClosedError{}
	}
	return nil
}

// RequestProgress implements watch.ProgressRequester.
func (w *namespacedWatcher) RequestProgress() { watch.RequestProgress(w.inner) }

// AnswersProgress implements watch.ProgressAnswerer.
func (w *namespacedWatcher) AnswersProgress() bool { return watch.AnswersProgress(w.inner) }

// CreatedRevision implements watch.CreatedRevisionReporter.
func (w *namespacedWatcher) CreatedRevision() (int64, bool) { return watch.CreatedRevision(w.inner) }
