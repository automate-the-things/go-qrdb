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

package service

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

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
