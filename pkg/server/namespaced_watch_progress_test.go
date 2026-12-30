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

package server

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// silentWatcher answers no progress request: it is no ProgressRequester.
type silentWatcher struct{ watch.Watcher }

// answeringWatcher answers progress requests.
type answeringWatcher struct{ watch.Watcher }

func (answeringWatcher) RequestProgress() {}

// TestNamespacedWatcher_AnswersProgress proves the wrapper answers progress requests only when the watch it
// wraps does, though it is itself a ProgressRequester.
func TestNamespacedWatcher_AnswersProgress(t *testing.T) {
	if !watch.AnswersProgress(&namespacedWatcher{inner: answeringWatcher{}}) {
		t.Error("wrapping an answering watch: AnswersProgress = false, want true")
	}
	if watch.AnswersProgress(&namespacedWatcher{inner: silentWatcher{}}) {
		t.Error("wrapping a silent watch: AnswersProgress = true, want false")
	}
}

// unknownRevWatcher is a watcher that cannot say its registration revision.
type unknownRevWatcher struct{}

func (unknownRevWatcher) Events() <-chan watch.WatchResponse { return nil }
func (unknownRevWatcher) WatchID() int64                     { return 1 }
func (unknownRevWatcher) Close() error                       { return nil }
func (unknownRevWatcher) Err() error                         { return nil }

// knownRevWatcher reports the registration revision it was built with.
type knownRevWatcher struct {
	unknownRevWatcher
	rev int64
}

func (w knownRevWatcher) CreatedRevision() (int64, bool) { return w.rev, true }

// TestNamespacedWatcher_CreatedRevisionKeepsAvailability: the namespaced
// wrapper reports its inner watcher's registration revision as known, and
// an inner watcher that cannot say as unknown -- never as a known revision
// 0 (#2328).
func TestNamespacedWatcher_CreatedRevisionKeepsAvailability(t *testing.T) {
	if rev, ok := watch.CreatedRevision(&namespacedWatcher{inner: knownRevWatcher{rev: 42}}); !ok || rev != 42 {
		t.Errorf("over a reporting watcher: got (%d, %v), want (42, true)", rev, ok)
	}
	if rev, ok := watch.CreatedRevision(&namespacedWatcher{inner: unknownRevWatcher{}}); ok {
		t.Errorf("over a watcher that cannot say: got (%d, true), want unknown", rev)
	}
}
