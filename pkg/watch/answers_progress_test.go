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
