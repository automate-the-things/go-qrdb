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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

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
