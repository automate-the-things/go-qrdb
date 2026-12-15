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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// liveKeys puts each key live and returns the keys the watcher delivers
// before the marker key, which the watcher must match, arrives.
func liveKeys(t *testing.T, h *Hub, w Watcher, marker string, keys ...string) []string {
	t.Helper()
	for i, k := range append(keys, marker) {
		h.NotifyPut([]byte(k), &kv.KeyValue{Key: []byte(k), Value: []byte("v"), ModRevision: int64(i + 1)}, nil)
	}
	var got []string
	deadline := time.After(3 * time.Second)
	for {
		select {
		case resp := <-w.Events():
			for _, ev := range resp.Events {
				if string(ev.Kv.Key) == marker {
					return got
				}
				got = append(got, string(ev.Kv.Key))
			}
		case <-deadline:
			t.Fatalf("marker %q not delivered; got %v", marker, got)
		}
	}
}

func TestHub_RangeWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t.Run("range under a prefix", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		// [app/b, app/d) under the prefix app/.
		w, err := h.WatchPrefix(ctx, "app/", WithRange([]byte("b"), []byte("d")))
		if err != nil {
			t.Fatal(err)
		}
		got := liveKeys(t, h, w, "app/c-marker", "app/a", "app/b", "app/bz", "app/d", "app/e", "other/c", "app")
		if strings.Join(got, ",") != "app/b,app/bz" {
			t.Fatalf("range [app/b, app/d) delivered %v, want [app/b app/bz]", got)
		}
	})

	t.Run("empty end runs to the end of the prefix", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		w, err := h.WatchPrefix(ctx, "app/", WithRange([]byte("c"), nil))
		if err != nil {
			t.Fatal(err)
		}
		got := liveKeys(t, h, w, "app/zz", "app/a", "app/c", "app/x", "apq", "b")
		if strings.Join(got, ",") != "app/c,app/x" {
			t.Fatalf("range [app/c, end of app/) delivered %v, want [app/c app/x]", got)
		}
	})

	t.Run("empty prefix and end is every key from start", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		w, err := h.WatchPrefix(ctx, "", WithRange([]byte("m"), nil))
		if err != nil {
			t.Fatal(err)
		}
		got := liveKeys(t, h, w, "zz", "a", "m", "q")
		if strings.Join(got, ",") != "m,q" {
			t.Fatalf("range [m, all) delivered %v, want [m q]", got)
		}
	})

	t.Run("replay matches the range only", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		h.SetHistory(&fakeHistory{
			current: 4,
			changes: []fakeChange{
				{1, "app/a", false, "1"},
				{2, "app/b", false, "2"},
				{3, "app/c", false, "3"},
				{4, "app/d", false, "4"},
			},
		})
		w, err := h.WatchPrefix(ctx, "app/", WithRange([]byte("b"), []byte("d")), WithStartRevision(1))
		if err != nil {
			t.Fatal(err)
		}
		got := collectN(t, w, 3) // Created + app/b + app/c
		if !got[0].Created {
			t.Fatalf("first not Created: %+v", got[0])
		}
		if k1, k2 := string(got[1].Events[0].Kv.Key), string(got[2].Events[0].Kv.Key); k1 != "app/b" || k2 != "app/c" {
			t.Fatalf("replay delivered %q, %q; want app/b, app/c", k1, k2)
		}
	})

	t.Run("cancel removes the range watcher", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		w, err := h.WatchPrefix(ctx, "app/", WithRange([]byte("zzz"), []byte("zzzz")))
		if err != nil {
			t.Fatal(err)
		}
		if h.WatchCount() != 1 {
			t.Fatalf("WatchCount = %d, want 1", h.WatchCount())
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if h.WatchCount() != 0 {
			t.Fatalf("WatchCount after Close = %d, want 0", h.WatchCount())
		}
	})
}

func TestHub_ReplayOneRevisionPerResponse(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.SetHistory(&fakeHistory{
		current: 3,
		changes: []fakeChange{
			{2, "k/a", false, "1"},
			{2, "k/b", false, "2"},
			{2, "k/c", true, ""},
			{3, "k/a", false, "3"},
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w, err := h.WatchPrefix(ctx, "k/", WithStartRevision(1))
	if err != nil {
		t.Fatal(err)
	}
	got := collectN(t, w, 3) // Created + revision 2 + revision 3
	if got[1].Revision != 2 || len(got[1].Events) != 3 {
		t.Fatalf("revision 2 response = %+v, want its 3 events in one response", got[1])
	}
	for i, want := range []string{"k/a", "k/b", "k/c"} {
		if k := string(got[1].Events[i].Kv.Key); k != want {
			t.Fatalf("revision 2 event %d key = %q, want %q", i, k, want)
		}
	}
	if got[1].Events[2].Type != EventDelete {
		t.Fatalf("revision 2 event 2 type = %v, want delete", got[1].Events[2].Type)
	}
	if got[2].Revision != 3 || len(got[2].Events) != 1 {
		t.Fatalf("revision 3 response = %+v, want one event", got[2])
	}
}

func TestHub_Fragment(t *testing.T) {
	big := strings.Repeat("x", 100)
	changes := make([]fakeChange, 0, 5)
	for _, k := range []string{"f/a", "f/b", "f/c", "f/d", "f/e"} {
		changes = append(changes, fakeChange{2, k, false, big})
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t.Run("a revision past the limit is split", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		h.SetHistory(&fakeHistory{current: 2, changes: changes})
		// Each event encodes to 113 bytes (key 3, value 100, mod revision):
		// two fit in 250 past the response overhead, so 5 events go 2+2+1.
		w, err := h.WatchPrefix(ctx, "f/", WithStartRevision(1), WithFragment(fragmentResponseOverhead+250))
		if err != nil {
			t.Fatal(err)
		}
		got := collectN(t, w, 4)[1:] // past Created
		var keys []string
		for i, r := range got {
			wantFragment := i < len(got)-1
			if r.Fragment != wantFragment {
				t.Fatalf("response %d Fragment = %v, want %v", i, r.Fragment, wantFragment)
			}
			if r.Revision != 2 {
				t.Fatalf("response %d Revision = %d, want 2", i, r.Revision)
			}
			for _, ev := range r.Events {
				keys = append(keys, string(ev.Kv.Key))
			}
		}
		if n := []int{len(got[0].Events), len(got[1].Events), len(got[2].Events)}; n[0] != 2 || n[1] != 2 || n[2] != 1 {
			t.Fatalf("fragment sizes = %v, want [2 2 1]", n)
		}
		if strings.Join(keys, ",") != "f/a,f/b,f/c,f/d,f/e" {
			t.Fatalf("joined fragments = %v, want every event in order", keys)
		}
	})

	t.Run("within the limit is one response", func(t *testing.T) {
		h := NewHub()
		defer h.Close()
		h.SetHistory(&fakeHistory{current: 2, changes: changes})
		w, err := h.WatchPrefix(ctx, "f/", WithStartRevision(1), WithFragment(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		got := collectN(t, w, 2)
		if got[1].Fragment || len(got[1].Events) != 5 {
			t.Fatalf("response = Fragment %v with %d events, want one whole response of 5", got[1].Fragment, len(got[1].Events))
		}
	})

	t.Run("many short events split by their encoded size", func(t *testing.T) {
		// 1000 deletes of 4-byte keys: 4000 bytes of keys, under the limit,
		// but each event also carries its type, revisions and framing.
		const limit = 8000
		events := make([]*Event, 1000)
		for i := range events {
			events[i] = &Event{Type: EventDelete, Kv: &kv.KeyValue{
				Key: []byte(fmt.Sprintf("%04d", i)), ModRevision: 1 << 40, CreateRevision: 1<<40 - 1,
			}}
		}
		parts := fragment(WatchResponse{Revision: 1 << 40, Events: events}, limit)
		if len(parts) < 2 {
			t.Fatalf("1000 short events sent in %d response, want them split", len(parts))
		}
		joined := 0
		for i, p := range parts {
			size := fragmentResponseOverhead
			for _, ev := range p.Events {
				size += eventSize(ev)
			}
			if size > limit {
				t.Fatalf("part %d counts %d bytes, over %d", i, size, limit)
			}
			joined += len(p.Events)
		}
		if joined != len(events) {
			t.Fatalf("parts carry %d events, want %d", joined, len(events))
		}
		// Key 6, two 6-byte revisions 7 each: KeyValue 20; type 2 and Kv
		// 22: Event 24; with its tag and length in the response, 26.
		if got := eventSize(events[0]); got != 26 {
			t.Fatalf("eventSize = %d, want 26", got)
		}
	})

	t.Run("one event past the limit travels alone", func(t *testing.T) {
		resp := WatchResponse{Events: []*Event{{Kv: &kv.KeyValue{Key: []byte("k"), Value: []byte(big)}}}}
		parts := fragment(resp, 10)
		if len(parts) != 1 || parts[0].Fragment || len(parts[0].Events) != 1 {
			t.Fatalf("fragment of one event = %+v, want it whole", parts)
		}
	})
}
