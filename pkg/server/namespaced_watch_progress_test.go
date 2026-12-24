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
