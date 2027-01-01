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

package watch

import "testing"

// silentWatcher answers no progress request: it is no ProgressRequester.
type silentWatcher struct{ Watcher }

// answeringWatcher answers progress requests.
type answeringWatcher struct{ Watcher }

func (answeringWatcher) RequestProgress() {}

// TestAnswersProgress proves a watch answers progress requests when it is a
// ProgressRequester, and a wrapping watch only when the one it wraps does.
func TestAnswersProgress(t *testing.T) {
	cases := []struct {
		name string
		w    Watcher
		want bool
	}{
		{"requester", answeringWatcher{}, true},
		{"not a requester", silentWatcher{}, false},
		{"guarded requester", &Guarded{inner: answeringWatcher{}}, true},
		{"guarded silent watch", &Guarded{inner: silentWatcher{}}, false},
		{"guarded guarded silent watch", &Guarded{inner: &Guarded{inner: silentWatcher{}}}, false},
	}
	for _, tc := range cases {
		if got := AnswersProgress(tc.w); got != tc.want {
			t.Errorf("%s: AnswersProgress = %v, want %v", tc.name, got, tc.want)
		}
	}
}
