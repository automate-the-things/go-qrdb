//go:build qrdb_etcd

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

package etcd

import (
	"context"
	"io"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// openedWatch records how the watch service was called for one create.
type openedWatch struct {
	method string // "Watch" or "WatchPrefix"
	key    string
	opts   watch.WatchOptions
}

// createOnce runs one create request through the Watch handler and returns
// how it called the watch service and what it sent.
func createOnce(t *testing.T, cr *pb.WatchCreateRequest) (*openedWatch, []*pb.WatchResponse) {
	t.Helper()
	var got *openedWatch
	record := func(method string) func(context.Context, string, ...watch.WatchOption) (watch.Watcher, error) {
		return func(_ context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error) {
			got = &openedWatch{method: method, key: key, opts: watch.ApplyWatchOptions(opts)}
			return newMockWatcher(1, 0), nil
		}
	}
	svc := &mockWatchServicer{watchFn: record("Watch"), watchPrefixFn: record("WatchPrefix")}
	srv := &watchServer{watchSvc: svc, mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	stream.recvCh <- &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: cr}}
	stream.recvErr = io.EOF
	close(stream.recvCh)
	_ = srv.Watch(stream)
	return got, stream.getSent()
}

func TestWatch_RangeEndMapping(t *testing.T) {
	cases := []struct {
		name               string
		key, end           string
		method, prefix     string
		hasRange           bool
		rangeStart, rangeE string
	}{
		{name: "single key", key: "/a/b", method: "Watch", prefix: "/a/b"},
		{name: "prefix", key: "/a/", end: "/a0", method: "WatchPrefix", prefix: "/a/"},
		{name: "from key", key: "/a/k", end: "\x00", method: "WatchPrefix", prefix: "", hasRange: true, rangeStart: "/a/k"},
		{name: "range", key: "/a/b", end: "/a/d", method: "WatchPrefix", prefix: "/a/", hasRange: true, rangeStart: "b", rangeE: "d"},
		{name: "range no shared prefix", key: "a", end: "z", method: "WatchPrefix", prefix: "", hasRange: true, rangeStart: "a", rangeE: "z"},
		{name: "range end extends key", key: "/a", end: "/a/z", method: "WatchPrefix", prefix: "/a", hasRange: true, rangeStart: "", rangeE: "/z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cr := &pb.WatchCreateRequest{Key: []byte(tc.key)}
			if tc.end != "" {
				cr.RangeEnd = []byte(tc.end)
			}
			got, _ := createOnce(t, cr)
			if got == nil {
				t.Fatal("watch service not called")
			}
			if got.method != tc.method || got.key != tc.prefix {
				t.Fatalf("called %s(%q), want %s(%q)", got.method, got.key, tc.method, tc.prefix)
			}
			if got.opts.HasRange != tc.hasRange {
				t.Fatalf("HasRange = %v, want %v", got.opts.HasRange, tc.hasRange)
			}
			if tc.hasRange && (string(got.opts.RangeStart) != tc.rangeStart || string(got.opts.RangeEnd) != tc.rangeE) {
				t.Fatalf("range = [%q, %q), want [%q, %q)", got.opts.RangeStart, got.opts.RangeEnd, tc.rangeStart, tc.rangeE)
			}
		})
	}
}

func TestWatch_RangeEndNotAboveKeyRefused(t *testing.T) {
	got, sent := createOnce(t, &pb.WatchCreateRequest{Key: []byte("/b"), RangeEnd: []byte("/a")})
	if got != nil {
		t.Fatalf("watch service called for an empty range: %+v", got)
	}
	if len(sent) != 1 || !sent[0].Created || !sent[0].Canceled || sent[0].WatchId != invalidWatchID {
		t.Fatalf("sent %+v, want one failed create", sent)
	}
}

func TestWatch_CreateOptionsMapping(t *testing.T) {
	got, _ := createOnce(t, &pb.WatchCreateRequest{
		Key:           []byte("/k"),
		StartRevision: 7,
		PrevKv:        true,
		Fragment:      true,
		Filters:       []pb.WatchCreateRequest_FilterType{pb.WatchCreateRequest_NOPUT, pb.WatchCreateRequest_NODELETE},
	})
	if got == nil {
		t.Fatal("watch service not called")
	}
	o := got.opts
	if o.StartRevision != 7 || !o.PrevKV || o.FragmentBytes != watchFragmentBytes {
		t.Fatalf("options = %+v, want start 7, prev_kv, fragment %d", o, watchFragmentBytes)
	}
	if len(o.Filters) != 2 || o.Filters[0] != watch.WatchFilterNoPut || o.Filters[1] != watch.WatchFilterNoDelete {
		t.Fatalf("filters = %v, want [NoPut NoDelete]", o.Filters)
	}

	plain, _ := createOnce(t, &pb.WatchCreateRequest{Key: []byte("/k")})
	if p := plain.opts; p.PrevKV || p.FragmentBytes != 0 || len(p.Filters) != 0 || p.StartRevision != 0 {
		t.Fatalf("plain create options = %+v, want none", p)
	}
}

func TestForwardEvents_SkipsHubCreatedAndKeepsFragment(t *testing.T) {
	srv := &watchServer{mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	stream := newMockWatchStream(context.Background())
	mw := newMockWatcher(1, 3)
	ev := func(k string) *watch.Event {
		return &watch.Event{Type: watch.EventPut, Kv: &kv.KeyValue{Key: []byte(k), ModRevision: 5}}
	}
	mw.events <- watch.WatchResponse{Created: true, Revision: 5}
	mw.events <- watch.WatchResponse{Revision: 5, Events: []*watch.Event{ev("a")}, Fragment: true}
	mw.events <- watch.WatchResponse{Revision: 5, Events: []*watch.Event{ev("b")}}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}

	srv.forwardEvents(stream, 1, testWatch(mw), nil, func(error) {})

	sent := stream.getSent()
	if len(sent) != 2 {
		t.Fatalf("sent %d responses, want 2 (the hub's Created is not forwarded)", len(sent))
	}
	if !sent[0].Fragment || sent[1].Fragment {
		t.Fatalf("Fragment flags = %v, %v; want true, false", sent[0].Fragment, sent[1].Fragment)
	}
}

func TestKeyPrefixEnd(t *testing.T) {
	for in, want := range map[string]string{"/a/": "/a0", "a\xff": "b", "\xff\xff": "\x00"} {
		if got := string(keyPrefixEnd([]byte(in))); got != want {
			t.Errorf("keyPrefixEnd(%q) = %q, want %q", in, got, want)
		}
	}
}
