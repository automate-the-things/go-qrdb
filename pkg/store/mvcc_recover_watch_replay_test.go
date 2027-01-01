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

package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// historyWatchOutcome opens a start-revision watch on key and follows it until
// it either fails (at open or on its stream) or syncs (its post-replay
// Progress response). It reports whether the watch synced and, as problem, a
// description of a silent skip -- a watch that synced without replaying the
// key's history -- or of any other outcome than failing closed or syncing with
// that history. It touches no *testing.T, so watcher goroutines can call it.
func historyWatchOutcome(hub *watch.Hub, key string) (synced bool, problem string) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := hub.Watch(ctx, key, watch.WithStartRevision(1), watch.WithProgressNotify())
	if err != nil {
		var compacted *watch.CompactedError
		if errors.Is(err, watch.ErrStartRevisionUnsupported) || errors.As(err, &compacted) {
			return false, ""
		}
		return false, fmt.Sprintf("start-revision watch = %v, want a watcher, ErrStartRevisionUnsupported or a CompactedError", err)
	}
	var created *watch.WatchResponse
	replayed := 0
	deadline := time.After(10 * time.Second)
	for {
		select {
		case resp, ok := <-w.Events():
			if !ok {
				if w.Err() == nil {
					return false, "watch closed with no error before it synced"
				}
				return false, ""
			}
			switch {
			case resp.Created:
				created = &resp
			case resp.Progress:
				if created == nil || created.Revision == 0 {
					return true, "watch synced with Created at revision 0"
				}
				if replayed == 0 {
					return true, "watch synced with no history replayed"
				}
				return true, ""
			default:
				replayed += len(resp.Events)
			}
		case <-deadline:
			return false, fmt.Sprintf("start-revision watch neither failed nor synced (Created %+v, %d events replayed)", created, replayed)
		}
	}
}

// TestRecoverFromSnapshot_HistoryWatchNeverSyncsSilently drives the real
// RecoverFromSnapshot of an MVCC state machine over and over while
// start-revision watches open on its hub. Recovery detaches the hub's history
// before it clears the store and attaches the replacement engine's after it
// commits (#1804 round 10 F7): every watch that overlaps that window must
// either fail closed or sync with the key's history replayed, never sync at
// revision 0 or with nothing replayed. Raft only: snapshot recovery is a
// replicated state machine's path; a standalone store has none.
func TestRecoverFromSnapshot_HistoryWatchNeverSyncsSilently(t *testing.T) {
	src := openMVCCWithHub(t, watch.NewHub(), "a", "b")
	want := snapshotOf(t, src)

	hub := watch.NewHub()
	dst := openMVCCWithHub(t, hub, "a", "old")
	if synced, problem := historyWatchOutcome(hub, "a"); !synced || problem != "" {
		t.Fatalf("before recovery: synced=%v %s, want a synced watch with history", synced, problem)
	}

	const recoveries = 25
	done := make(chan struct{})
	var recoverErr error
	go func() {
		defer close(done)
		for i := 0; i < recoveries; i++ {
			if err := dst.RecoverFromSnapshot(context.Background(), bytes.NewReader(want), nil); err != nil {
				recoverErr = err
				return
			}
		}
	}()

	const watchers = 4
	var (
		mu    sync.Mutex
		skips []string
		wg    sync.WaitGroup
	)
	for i := 0; i < watchers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, problem := historyWatchOutcome(hub, "a"); problem != "" {
					mu.Lock()
					skips = append(skips, problem)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	<-done

	if recoverErr != nil {
		t.Fatalf("RecoverFromSnapshot: %v", recoverErr)
	}
	if len(skips) > 0 {
		t.Fatalf("%d start-revision watches across recovery neither failed closed nor synced with history: %v", len(skips), skips)
	}
	if synced, problem := historyWatchOutcome(hub, "a"); !synced || problem != "" {
		t.Fatalf("after recovery: synced=%v %s, want a synced watch with history", synced, problem)
	}
}
