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

// TestHub_NotifyChanges_OneResponsePerRevision pins that the changes of one
// revision, a transaction's puts and deletes, reach a watcher as one
// response carrying all of its events of that revision in order, the next
// revision as the next response, and that each watcher's filters and
// prev_kv apply per event.
func TestHub_NotifyChanges_OneResponsePerRevision(t *testing.T) {
	h := NewHub()
	ctx := context.Background()
	all, err := h.WatchPrefix(ctx, "t/", WithPrevKV())
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	noDel, err := h.WatchPrefix(ctx, "t/", WithFilters(WatchFilterNoDelete))
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	exact, err := h.Watch(ctx, "t/b")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	other, err := h.WatchPrefix(ctx, "u/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	at := func(key string, rev int64) *kv.KeyValue {
		return &kv.KeyValue{Key: []byte(key), Value: []byte("v"), ModRevision: rev}
	}
	prev := &kv.KeyValue{Key: []byte("t/b"), Value: []byte("old")}
	h.NotifyChanges([]Change{
		{Type: EventPut, Key: []byte("t/a"), Kv: at("t/a", 5)},
		{Type: EventDelete, Key: []byte("t/b"), Kv: &kv.KeyValue{Key: []byte("t/b"), ModRevision: 5}, PrevKv: prev},
		{Type: EventPut, Key: []byte("t/c"), Kv: at("t/c", 5)},
		{Type: EventPut, Key: []byte("t/d"), Kv: at("t/d", 6)},
	})

	recv := func(name string, w Watcher) WatchResponse {
		t.Helper()
		select {
		case resp := <-w.Events():
			return resp
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out waiting for a response", name)
		}
		return WatchResponse{}
	}
	keys := func(resp WatchResponse) string {
		var out string
		for _, ev := range resp.Events {
			out += string(ev.Kv.Key) + " "
		}
		return out
	}

	if r := recv("all", all); r.Revision != 5 || keys(r) != "t/a t/b t/c " || r.Events[1].Type != EventDelete || r.Events[1].PrevKv != prev {
		t.Fatalf("all at 5 = rev %d [%s], want one response t/a t/b(deleted, prev) t/c", r.Revision, keys(r))
	}
	if r := recv("all", all); r.Revision != 6 || keys(r) != "t/d " {
		t.Fatalf("all at 6 = rev %d [%s], want t/d", r.Revision, keys(r))
	}
	if r := recv("noDel", noDel); r.Revision != 5 || keys(r) != "t/a t/c " || r.Events[0].PrevKv != nil {
		t.Fatalf("noDel at 5 = rev %d [%s], want t/a t/c without prev_kv", r.Revision, keys(r))
	}
	if r := recv("noDel", noDel); r.Revision != 6 || keys(r) != "t/d " {
		t.Fatalf("noDel at 6 = rev %d [%s], want t/d", r.Revision, keys(r))
	}
	if r := recv("exact", exact); r.Revision != 5 || keys(r) != "t/b " || r.Events[0].PrevKv != nil {
		t.Fatalf("exact at 5 = rev %d [%s], want t/b alone", r.Revision, keys(r))
	}
	for name, w := range map[string]Watcher{"exact": exact, "other": other} {
		select {
		case r := <-w.Events():
			t.Fatalf("%s got an extra response %+v", name, r)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// A live revision too large for a watcher's fragment size is split as the
// replay splits one: every part but the last marked Fragment, all at the
// revision, the events in order. A watcher without the option gets it whole.
func TestHub_NotifyChanges_FragmentsLiveRevision(t *testing.T) {
	h := NewHub()
	ctx := context.Background()
	frag, err := h.WatchPrefix(ctx, "f/", WithFragment(fragmentResponseOverhead+200))
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	whole, err := h.WatchPrefix(ctx, "f/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	var changes []Change
	for i := range 6 {
		key := fmt.Sprintf("f/%d", i)
		changes = append(changes, Change{Type: EventPut, Key: []byte(key), Kv: &kv.KeyValue{Key: []byte(key), Value: make([]byte, 80), ModRevision: 9}})
	}
	h.NotifyChanges(changes)

	recv := func(w Watcher) WatchResponse {
		t.Helper()
		select {
		case resp := <-w.Events():
			return resp
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a response")
		}
		return WatchResponse{}
	}
	var got []string
	for parts := 0; ; parts++ {
		r := recv(frag)
		if r.Revision != 9 {
			t.Fatalf("part %d at revision %d, want 9", parts, r.Revision)
		}
		for _, ev := range r.Events {
			got = append(got, string(ev.Kv.Key))
		}
		if !r.Fragment {
			if parts == 0 {
				t.Fatal("the revision came whole, want it split")
			}
			break
		}
	}
	if strings.Join(got, ",") != "f/0,f/1,f/2,f/3,f/4,f/5" {
		t.Fatalf("fragmented events = %v, want f/0..f/5 in order", got)
	}
	if r := recv(whole); r.Fragment || len(r.Events) != 6 {
		t.Fatalf("watcher without fragmentation got %d events, Fragment %v; want all 6 in one response", len(r.Events), r.Fragment)
	}
}

// TestHub_NotifyChanges_NoWatchers pins that changes with no watcher, or no
// changes, deliver nothing and do not panic, a closed hub included.
func TestHub_NotifyChanges_NoWatchers(t *testing.T) {
	h := NewHub()
	h.NotifyChanges(nil)
	h.NotifyChanges([]Change{{Type: EventPut, Key: []byte("k"), Kv: &kv.KeyValue{Key: []byte("k"), ModRevision: 2}}})
	h.Close()
	h.NotifyChanges([]Change{{Type: EventPut, Key: []byte("k")}})
}
