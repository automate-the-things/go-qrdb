//go:build qrdb_etcd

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

package etcd

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// rangeDeleteHistory is a history whose one revision, rev, deletes n short
// keys: a range delete of many keys with no values.
type rangeDeleteHistory struct {
	rev int64
	n   int
}

func (h *rangeDeleteHistory) CurrentRevision() int64              { return h.rev }
func (h *rangeDeleteHistory) CompactedRevision(_, _ []byte) int64 { return 0 }

func (h *rangeDeleteHistory) Replay(startRev, endRev int64, keyMatch func([]byte) bool, _ bool, fn func(*watch.Event) bool) error {
	if h.rev < startRev || h.rev > endRev {
		return nil
	}
	for i := 0; i < h.n; i++ {
		key := []byte(fmt.Sprintf("k/%07d", i))
		if !keyMatch(key) {
			continue
		}
		ev := &watch.Event{Type: watch.EventDelete, Kv: &kv.KeyValue{Key: key, ModRevision: h.rev, CreateRevision: h.rev - 1}}
		if !fn(ev) {
			return nil
		}
	}
	return nil
}

// TestWatch_FragmentBoundsEncodedSize replays a revision of many short
// deleted keys to a watch that asked for fragment: the keys alone are under
// etcd's request limit, the encoded events several times over it. Every
// response the client receives must encode within the limit, and together
// they must carry every event of the revision, the last one not a fragment.
func TestWatch_FragmentBoundsEncodedSize(t *testing.T) {
	const n = 150000 // 9-byte keys: 1.35 MB of keys, about 4.6 MB encoded
	if n*len("k/0000000") >= watchFragmentBytes {
		t.Fatalf("the keys alone (%d bytes) must stay under the limit %d", n*9, watchFragmentBytes)
	}
	hub := watch.NewHub()
	defer hub.Close()
	hub.SetHistory(&rangeDeleteHistory{rev: 1 << 40, n: n})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cr := &pb.WatchCreateRequest{Key: []byte("k/"), RangeEnd: []byte("k0"), StartRevision: 1 << 40, Fragment: true}
	svc := &mockWatchServicer{watchFn: hub.Watch, watchPrefixFn: hub.WatchPrefix}
	srv := &watchServer{watchSvc: svc, mvccSvc: revisionMVCC(0), clusterID: 1, memberID: 2}
	w, err := srv.openWatch(ctx, cr)
	if err != nil {
		t.Fatal(err)
	}
	stream := newMockWatchStream(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.forwardEvents(stream, 1, testWatch(w), nil, func(error) {})
	}()

	events := func(resps []*pb.WatchResponse) int {
		total := 0
		for _, r := range resps {
			total += len(r.Events)
		}
		return total
	}
	require.Eventually(t, func() bool { return events(stream.getSent()) >= n },
		20*time.Second, 10*time.Millisecond, "the revision's %d events were not all sent", n)
	sent := stream.getSent()
	if total := events(sent); total != n {
		t.Fatalf("received %d events, want %d", total, n)
	}
	cancel()
	<-done

	if len(sent) < 2 {
		t.Fatalf("revision sent in %d response, want it split", len(sent))
	}
	for i, r := range sent {
		if size := proto.Size(r); size > watchFragmentBytes {
			t.Fatalf("response %d encodes to %d bytes, over the limit %d", i, size, watchFragmentBytes)
		}
		if want := i < len(sent)-1; r.Fragment != want {
			t.Fatalf("response %d Fragment = %v, want %v", i, r.Fragment, want)
		}
	}
}
