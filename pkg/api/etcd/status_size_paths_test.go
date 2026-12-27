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

//go:build qrdb_etcd && !integration

package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func sizeKeys(n int) []*kv.KeyValue {
	keys := make([]*kv.KeyValue, n)
	for i := range keys {
		keys[i] = &kv.KeyValue{Key: []byte(fmt.Sprintf("k%04d", i)), Value: bytes.Repeat([]byte("v"), 10)}
	}
	return keys
}

// TestStatus_SizeOneWalkInFlight checks that a caller cannot pile up walks
// by asking for the size and giving up: however many callers probe a newer
// revision and cancel while a walk runs, no second walk starts until it ends,
// and then exactly one follow-up walk runs for every caller the first one
// left behind.
func TestStatus_SizeOneWalkInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pinned []int64
		rev := int64(5)
		mock := keyspaceOf(sizeKeys(3), &rev, &pinned)
		var mu sync.Mutex
		started, inFlight, maxInFlight := 0, 0, 0
		release := make(chan struct{})
		letGo := sync.OnceFunc(func() { close(release) })
		defer letGo() // a failed check leaves no walk blocked in the bubble
		read := mock.rangeFn
		mock.currentRevisionFn = func(context.Context) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			return rev, nil
		}
		mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			mu.Lock()
			at := rev // the walk reads the store as it is when it starts
			started++
			inFlight++
			maxInFlight = max(maxInFlight, inFlight)
			first := started == 1
			mu.Unlock()
			if first {
				<-release
			}
			kvs, count, _, err := read(ctx, start, end, opts...)
			mu.Lock()
			inFlight--
			mu.Unlock()
			return kvs, count, at, err
		}
		s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

		gone, cancel := context.WithCancel(context.Background())
		cancel()
		for i := range 10 {
			if _, _, err := s.databaseSize(gone); !errors.Is(err, context.Canceled) {
				t.Fatalf("given-up caller %d: err = %v, want context.Canceled", i, err)
			}
			if i == 0 {
				synctest.Wait() // the walk has read revision 5 and blocks
			}
			mu.Lock()
			rev++ // a write lands between the calls
			mu.Unlock()
		}
		synctest.Wait() // a wrongly started walk has reached the store by now
		mu.Lock()
		walks := started
		mu.Unlock()
		if walks != 1 {
			t.Fatalf("walks started by 10 callers that gave up = %d, want 1", walks)
		}

		type answer struct {
			size, at int64
			err      error
		}
		got := make(chan answer, 1)
		go func() {
			size, at, err := s.databaseSize(context.Background())
			got <- answer{size, at, err}
		}()
		letGo()
		select {
		case a := <-got:
			if a.err != nil || a.size != 45 || a.at != 15 {
				t.Errorf("databaseSize = %d, %d, %v, want 45, 15, nil", a.size, a.at, a.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the caller behind the first walk never answered")
		}
		mu.Lock()
		defer mu.Unlock()
		if started != 2 || maxInFlight != 1 {
			t.Errorf("walks started = %d, most in flight = %d, want 2 and 1", started, maxInFlight)
		}
	})
}

// TestStatus_SizeConcurrentCallersShareOneFollowUp proves the P1 of #2341:
// many live callers that probe a revision newer than the walk in flight
// start no walk of their own; they wait for it and then share the one walk
// that follows it, so no more than one walk is ever in flight.
func TestStatus_SizeConcurrentCallersShareOneFollowUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pinned []int64
		rev := int64(5)
		mock := keyspaceOf(sizeKeys(3), &rev, &pinned)
		var mu sync.Mutex
		started, inFlight, maxInFlight, probes := 0, 0, 0, 0
		release := make(chan struct{})
		letGo := sync.OnceFunc(func() { close(release) })
		defer letGo() // a failed check leaves no walk blocked in the bubble
		read := mock.rangeFn
		mock.currentRevisionFn = func(context.Context) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			probes++
			return rev, nil
		}
		mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			mu.Lock()
			at := rev
			started++
			inFlight++
			maxInFlight = max(maxInFlight, inFlight)
			first := started == 1
			mu.Unlock()
			if first {
				<-release
			}
			kvs, count, _, err := read(ctx, start, end, opts...)
			mu.Lock()
			inFlight--
			mu.Unlock()
			return kvs, count, at, err
		}
		s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

		type answer struct {
			at  int64
			err error
		}
		const callers = 16
		got := make(chan answer, callers+1)
		ask := func() {
			_, at, err := s.databaseSize(context.Background())
			got <- answer{at, err}
		}
		go ask()
		synctest.Wait() // the first walk has reached the store and blocks
		mu.Lock()
		walks := started
		rev++ // a write lands while the first walk is in flight
		probes = 0
		mu.Unlock()
		if walks != 1 {
			t.Fatalf("walks that reached the store = %d, want 1", walks)
		}
		for range callers {
			go ask()
		}
		synctest.Wait() // every caller has probed and waits on the first walk
		mu.Lock()
		asked := probes
		mu.Unlock()
		if asked != callers {
			t.Fatalf("callers that probed the revision = %d, want %d", asked, callers)
		}
		letGo()
		for i := range callers + 1 {
			select {
			case a := <-got:
				if a.err != nil {
					t.Fatalf("caller %d: err = %v", i, a.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("caller %d never answered", i)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if started > 2 || maxInFlight != 1 {
			t.Errorf("%d concurrent callers: walks started = %d, most in flight = %d, want at most 2 and 1", callers, started, maxInFlight)
		}
	})
}

// TestStatus_SizeWalkEndsWithTheServer checks that the size walk runs on the
// server's lifetime: ending it ends a walk in flight, and the caller waiting
// on that walk fails with it.
func TestStatus_SizeWalkEndsWithTheServer(t *testing.T) {
	var pinned []int64
	rev := int64(2)
	mock := keyspaceOf(sizeKeys(1), &rev, &pinned)
	reading := make(chan struct{})
	mock.rangeFn = func(ctx context.Context, _, _ []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		close(reading)
		<-ctx.Done()
		return nil, 0, 0, ctx.Err()
	}
	work, stop := context.WithCancel(context.Background())
	defer stop()
	s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7, work: work}

	got := make(chan error, 1)
	go func() {
		_, _, err := s.databaseSize(context.Background())
		got <- err
	}()
	<-reading
	stop()
	select {
	case err := <-got:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("databaseSize after the server stopped: err = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the walk outlived the server")
	}
}

// TestServer_StopEndsTheWork checks that Start gives the Maintenance server
// the server's lifetime and that Stop ends it.
func TestServer_StopEndsTheWork(t *testing.T) {
	srv := newStartable("workdb", "127.0.0.1:0")
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	work := srv.work
	if work == nil || work.Err() != nil {
		srv.Stop()
		t.Fatalf("Start left the server's work %v, want a live context", work)
	}
	srv.Stop()
	if work.Err() == nil {
		t.Error("Stop left the server's work running")
	}
}

// TestStatus_SizeReadErrors checks that a failed revision probe or page read
// fails Status and caches nothing.
func TestStatus_SizeReadErrors(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name string
		set  func(m *mockMVCCKVServicer)
	}{
		{"probe", func(m *mockMVCCKVServicer) {
			m.currentRevisionFn = func(context.Context) (int64, error) { return 0, boom }
		}},
		{"page", func(m *mockMVCCKVServicer) {
			m.rangeFn = func(context.Context, []byte, []byte, ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
				return nil, 0, 0, boom
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pinned []int64
			rev := int64(3)
			mock := keyspaceOf(sizeKeys(2), &rev, &pinned)
			tc.set(mock)
			s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}
			if _, err := s.Status(context.Background(), &pb.StatusRequest{}); err == nil {
				t.Fatal("Status succeeded after a failed read")
			}
			if s.sizeRev != 0 {
				t.Errorf("sizeRev = %d after a failed walk, want 0", s.sizeRev)
			}
		})
	}
}

// TestStatus_SizeCallerGivesUp checks that a caller whose context ends while
// the walk runs returns its context's error, and that the walk still
// finishes and caches its size for the next caller.
func TestStatus_SizeCallerGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var pinned []int64
		rev := int64(4)
		n := 3
		mock := keyspaceOf(sizeKeys(n), &rev, &pinned)
		release := make(chan struct{})
		letGo := sync.OnceFunc(func() { close(release) })
		defer letGo() // a failed check leaves no walk blocked in the bubble
		pages := mock.rangeFn
		mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			<-release
			return pages(ctx, start, end, opts...)
		}
		s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := s.databaseSize(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("databaseSize with an ended context: err = %v, want context.Canceled", err)
		}
		letGo()

		synctest.Wait() // the walk has ended
		s.sizeMu.Lock()
		cached := s.sizeRev
		s.sizeMu.Unlock()
		if cached != 4 {
			t.Fatalf("walk did not cache revision 4 (sizeRev %d)", cached)
		}
		size, at, err := s.databaseSize(context.Background())
		if err != nil || size != int64(n*15) || at != 4 {
			t.Errorf("databaseSize = %d, %d, %v, want %d, 4, nil", size, at, err, n*15)
		}
	})
}
