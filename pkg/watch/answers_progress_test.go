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

import (
	"context"
	"testing"
)

// silentWatcher answers no progress request: it is no ProgressRequester.
type silentWatcher struct{ Watcher }

// answeringWatcher answers progress requests.
type answeringWatcher struct{ Watcher }

func (answeringWatcher) RequestProgress() {}

// TestAnswersProgress proves a watch answers progress requests when it is a
// ProgressRequester, and a wrapping watch only when the one it wraps does.
// TestCreatedRevision_WrapperKeepsAvailability: a Guarded around a watcher
// that cannot report its created revision cannot either -- it never turns the
// unknown revision into a known zero -- and one around a hub watcher reports
// the hub's.
func TestCreatedRevision_WrapperKeepsAvailability(t *testing.T) {
	if rev, ok := CreatedRevision(&Guarded{inner: silentWatcher{}}); ok {
		t.Fatalf("CreatedRevision = %d, true; want unavailable", rev)
	}
	if _, ok := CreatedRevision(&Guarded{inner: &Guarded{inner: silentWatcher{}}}); ok {
		t.Fatal("a doubly wrapped silent watcher reports a created revision")
	}
	h := NewHub()
	defer h.Close()
	h.MarkNotified(6)
	inner, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	g := NewGuarded(inner, make(chan struct{}), func() error { return nil })
	defer g.Close()
	if rev, ok := CreatedRevision(g); !ok || rev != 6 {
		t.Fatalf("CreatedRevision = %d, %v; want 6, true", rev, ok)
	}
}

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
