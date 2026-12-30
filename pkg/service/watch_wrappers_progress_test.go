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

package service

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// silentWatcher answers no progress request: it is no ProgressRequester.
type silentWatcher struct{ watch.Watcher }

// answeringWatcher answers progress requests.
type answeringWatcher struct{ watch.Watcher }

func (answeringWatcher) RequestProgress() {}

// TestAdmittedWatcher_AnswersProgress proves the wrapper answers progress requests only when the watch it
// wraps does, though it is itself a ProgressRequester.
func TestAdmittedWatcher_AnswersProgress(t *testing.T) {
	if !watch.AnswersProgress(&admittedWatcher{inner: answeringWatcher{}}) {
		t.Error("wrapping an answering watch: AnswersProgress = false, want true")
	}
	if watch.AnswersProgress(&admittedWatcher{inner: silentWatcher{}}) {
		t.Error("wrapping a silent watch: AnswersProgress = true, want false")
	}
}

// TestHardConfinedFilteredWatcher_AnswersProgress proves the wrapper answers progress requests only when the watch it
// wraps does, though it is itself a ProgressRequester.
func TestHardConfinedFilteredWatcher_AnswersProgress(t *testing.T) {
	if !watch.AnswersProgress(&hardConfinedFilteredWatcher{inner: answeringWatcher{}}) {
		t.Error("wrapping an answering watch: AnswersProgress = false, want true")
	}
	if watch.AnswersProgress(&hardConfinedFilteredWatcher{inner: silentWatcher{}}) {
		t.Error("wrapping a silent watch: AnswersProgress = true, want false")
	}
}

// plainWatcher is a watcher that cannot say its registration revision.
type plainWatcher struct{}

func (plainWatcher) Events() <-chan watch.WatchResponse { return nil }
func (plainWatcher) WatchID() int64                     { return 1 }
func (plainWatcher) Close() error                       { return nil }
func (plainWatcher) Err() error                         { return nil }

// revWatcher reports the registration revision it was built with.
type revWatcher struct {
	plainWatcher
	rev int64
}

func (w revWatcher) CreatedRevision() (int64, bool) { return w.rev, true }

// TestWatchWrappers_CreatedRevisionKeepsAvailability: the admitted and
// hard-confined wrappers report an inner watcher's registration revision
// as known, and an inner watcher that cannot say as unknown -- never as a
// known revision 0, which would put a populated database's Created header
// at zero instead of sending the listener to its fallback (#2328).
func TestWatchWrappers_CreatedRevisionKeepsAvailability(t *testing.T) {
	wrap := map[string]func(watch.Watcher) watch.Watcher{
		"admitted":      func(in watch.Watcher) watch.Watcher { return &admittedWatcher{inner: in} },
		"hard-confined": func(in watch.Watcher) watch.Watcher { return &hardConfinedFilteredWatcher{inner: in} },
	}
	for name, mk := range wrap {
		if rev, ok := watch.CreatedRevision(mk(revWatcher{rev: 42})); !ok || rev != 42 {
			t.Errorf("%s over a reporting watcher: got (%d, %v), want (42, true)", name, rev, ok)
		}
		if rev, ok := watch.CreatedRevision(mk(plainWatcher{})); ok {
			t.Errorf("%s over a watcher that cannot say: got (%d, true), want unknown", name, rev)
		}
	}
}
