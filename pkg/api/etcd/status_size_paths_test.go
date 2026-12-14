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

//go:build qrdb_etcd && !integration

package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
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

// TestStatus_SizePinsAfterTheStoreKeepsMoving checks that a walk whose pages
// keep reporting a newer revision is retried dbSizeLiveWalks times and then
// walked once more pinned to the newest revision seen, which it reports.
func TestStatus_SizePinsAfterTheStoreKeepsMoving(t *testing.T) {
	var pinned []int64
	rev := int64(20)
	n := dbSizePage + 3
	mock := keyspaceOf(sizeKeys(n), &rev, &pinned)
	pages := mock.rangeFn
	mock.rangeFn = func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		kvs, count, at, err := pages(ctx, start, end, opts...)
		if service.ApplyRangeOptions(opts).Revision == 0 {
			rev++ // a write lands after every live page
		}
		return kvs, count, at, err
	}
	s := &maintenanceServer{mvccSvc: mock, adminSvc: statusNode(), shardID: 7}

	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if want := int64(n * 15); resp.DbSize != want {
		t.Errorf("DbSize = %d, want %d", resp.DbSize, want)
	}
	// Each live walk reads two pages, the second reporting a newer revision
	// (21, 23, 25); the pinned walk reads at 25, the newest reported.
	want := []int64{0, 0, 0, 0, 0, 0, 25, 25}
	if fmt.Sprint(pinned) != fmt.Sprint(want) {
		t.Fatalf("pinned = %v, want %v", pinned, want)
	}
	if resp.Header.Revision != 25 {
		t.Errorf("Header.Revision = %d, want 25", resp.Header.Revision)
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
	var pinned []int64
	rev := int64(4)
	n := 3
	mock := keyspaceOf(sizeKeys(n), &rev, &pinned)
	release := make(chan struct{})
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
	close(release)

	deadline := time.Now().Add(5 * time.Second)
	for {
		s.sizeMu.Lock()
		cached := s.sizeRev
		s.sizeMu.Unlock()
		if cached == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("walk did not cache revision 4 (sizeRev %d)", cached)
		}
		time.Sleep(time.Millisecond)
	}
	size, at, err := s.databaseSize(context.Background())
	if err != nil || size != int64(n*15) || at != 4 {
		t.Errorf("databaseSize = %d, %d, %v, want %d, 4, nil", size, at, err, n*15)
	}
}
