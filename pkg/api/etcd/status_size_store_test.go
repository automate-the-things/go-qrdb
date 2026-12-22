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
	"context"
	"errors"
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// storeMVCC serves Range and CurrentRevision from a real MVCC store, so the
// Status size walk meets the store's key order, its compaction floor and the
// revision it reports.
type storeMVCC struct {
	*mockMVCCKVServicer
	st *mvcc.Store
}

func (m *storeMVCC) Range(_ context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return m.st.Range(start, end, opts...)
}

func (m *storeMVCC) CurrentRevision(context.Context) (int64, error) {
	return m.st.CommittedRevision(), nil
}

func newStoreMVCC(t *testing.T) *storeMVCC {
	t.Helper()
	st, err := mvcc.New(memory.NewStorage())
	if err != nil {
		t.Fatalf("mvcc.New: %v", err)
	}
	return &storeMVCC{mockMVCCKVServicer: &mockMVCCKVServicer{}, st: st}
}

func (m *storeMVCC) put(t *testing.T, key, value string) {
	t.Helper()
	if _, err := m.st.Put([]byte(key), []byte(value), 0); err != nil {
		t.Fatalf("Put %q: %v", key, err)
	}
	m.st.MarkCommitted(m.st.CurrentRevision())
}

func storeStatus(t *testing.T, m *storeMVCC) *pb.StatusResponse {
	t.Helper()
	s := &maintenanceServer{mvccSvc: m, adminSvc: statusNode(), shardID: 7}
	resp, err := s.Status(context.Background(), &pb.StatusRequest{})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return resp
}

// mixedKeys writes more than one page of keys of differing lengths, whose
// store order (length, then bytes) differs from byte order, and returns the
// sum of their key and value lengths.
func mixedKeys(t *testing.T, m *storeMVCC) int64 {
	t.Helper()
	var want int64
	for i := range dbSizePage + 57 {
		key := fmt.Sprintf("%0*d", 1+i%7, i)
		value := fmt.Sprintf("%0*d", 1+i%13, 0)
		m.put(t, key, value)
		want += int64(len(key) + len(value))
	}
	return want
}

// TestStatus_SizeStoreOrderAcrossPages checks that the size walk over a real
// store counts every key once when keys of mixed lengths span a page
// boundary: the cursor follows the store's order, not byte order.
func TestStatus_SizeStoreOrderAcrossPages(t *testing.T) {
	m := newStoreMVCC(t)
	want := mixedKeys(t, m)

	resp := storeStatus(t, m)
	if resp.DbSize != want {
		t.Errorf("DbSize = %d, want %d", resp.DbSize, want)
	}
	if rev := m.st.CommittedRevision(); resp.Header.Revision != rev {
		t.Errorf("Header.Revision = %d, want %d", resp.Header.Revision, rev)
	}
}

// TestStatus_SizeAfterCompactToCurrent checks that Status answers after the
// store is compacted to its current revision: a read pinned to that revision
// is refused, so the walk sizes the live snapshot instead.
func TestStatus_SizeAfterCompactToCurrent(t *testing.T) {
	m := newStoreMVCC(t)
	want := mixedKeys(t, m)
	rev := m.st.CommittedRevision()
	if err := m.st.CompactPrefix([]byte{}, rev); err != nil {
		t.Fatalf("CompactPrefix to %d: %v", rev, err)
	}
	var compacted *mvcc.RevisionCompactedError
	if _, _, _, err := m.st.Range([]byte{0}, []byte{0xff}, service.WithRevision(rev)); !errors.As(err, &compacted) {
		t.Fatalf("pinned read at the compacted revision: err = %v, want RevisionCompactedError", err)
	}

	resp := storeStatus(t, m)
	if resp.DbSize != want {
		t.Errorf("DbSize = %d, want %d", resp.DbSize, want)
	}
	if resp.Header.Revision != rev {
		t.Errorf("Header.Revision = %d, want %d", resp.Header.Revision, rev)
	}
}

// TestStatus_SizeEmptyStore checks that Status on a store with no writes
// reports a size of zero.
func TestStatus_SizeEmptyStore(t *testing.T) {
	resp := storeStatus(t, newStoreMVCC(t))
	if resp.DbSize != 0 {
		t.Errorf("DbSize = %d, want 0", resp.DbSize)
	}
}
