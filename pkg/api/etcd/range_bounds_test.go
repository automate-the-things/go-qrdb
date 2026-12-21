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
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	kv "github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// TestTxnRangeResponse_KeyOrderBeforeLimit: a Txn range op answers in key
// order, as Range does, whatever order the transaction's read returned the
// keys in, and its limit keeps the first keys of that order.
func TestTxnRangeResponse_KeyOrderBeforeLimit(t *testing.T) {
	read := service.OpResponse{Count: 4, Kvs: []*kv.KeyValue{
		{Key: []byte("s")}, {Key: []byte("\xff")}, {Key: []byte("a")}, {Key: []byte("\x00z")},
	}}
	keys := func(resp *pb.RangeResponse) []string {
		out := make([]string, 0, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			out = append(out, string(kv.Key))
		}
		return out
	}
	all := txnRangeResponse(&pb.RangeRequest{}, read, nil)
	if got, want := strings.Join(keys(all), ","), "\x00z,a,s,\xff"; got != want {
		t.Fatalf("keys = %q, want %q", got, want)
	}
	limited := txnRangeResponse(&pb.RangeRequest{Limit: 2}, read, nil)
	if got, want := strings.Join(keys(limited), ","), "\x00z,a"; got != want || !limited.More || limited.Count != 4 {
		t.Fatalf("limit 2: keys = %q more = %v count = %d, want %q true 4", got, limited.More, limited.Count, want)
	}
	if string(read.Kvs[0].Key) != "s" {
		t.Fatal("txnRangeResponse reordered the read it was given")
	}
}

// TestEtcdRangeBounds: each form of key and range_end maps onto the
// interval the store addresses, the same for every floor except where a range
// starts below the floor.
func TestEtcdRangeBounds(t *testing.T) {
	cases := []struct {
		name               string
		key, end, floor    []byte
		wantStart, wantEnd []byte
		wantNone           bool
	}{
		{"single key", []byte("k"), nil, allKeysStart, []byte("k"), nil, false},
		{"range", []byte("a"), []byte("c"), allKeysStart, []byte("a"), []byte("c"), false},
		{"from key", []byte("m"), []byte{0}, allKeysStart, []byte("m"), allKeysEnd, false},
		{"all keys, 0x00 accepted", []byte{0}, []byte{0}, allKeysStart, []byte{0}, allKeysEnd, false},
		{"all keys, 0x00 reserved", []byte{0}, []byte{0}, clientKeysStart, []byte{1}, allKeysEnd, false},
		{"from a 0x00 key, 0x00 reserved", []byte{0, 'a'}, []byte{0}, clientKeysStart, []byte{1}, allKeysEnd, false},
		{"from a 0x00 key, 0x00 accepted", []byte{0, 'a'}, []byte{0}, allKeysStart, []byte{0, 'a'}, allKeysEnd, false},
		{"range inside 0x00, 0x00 reserved", []byte{0, 'a'}, []byte{0, 'b'}, clientKeysStart, nil, nil, true},
		{"[0x00, 0x01), 0x00 reserved", []byte{0}, []byte{1}, clientKeysStart, nil, nil, true},
		{"[0x00, 0x01), 0x00 accepted", []byte{0}, []byte{1}, allKeysStart, []byte{0}, []byte{1}, false},
		{"0xff key from key", []byte{0xff, 0xff}, []byte{0}, clientKeysStart, []byte{0xff, 0xff}, allKeysEnd, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start, end, none := etcdRangeBounds(tc.key, tc.end, tc.floor)
			if none != tc.wantNone || !bytes.Equal(start, tc.wantStart) || !bytes.Equal(end, tc.wantEnd) || (tc.wantEnd == nil) != (end == nil) {
				t.Fatalf("etcdRangeBounds(%x, %x, %x) = [%x, %.8x) none=%v, want [%x, %.8x) none=%v",
					tc.key, tc.end, tc.floor, start, end, none, tc.wantStart, tc.wantEnd, tc.wantNone)
			}
		})
	}
	// The longest key of 0xff bytes a client can write sorts below the end
	// of every range to the end of the keyspace.
	longest := bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength)
	if _, end, _ := etcdRangeBounds([]byte{0}, []byte{0}, allKeysStart); bytes.Compare(longest, end) >= 0 {
		t.Fatal("the longest 0xff key is not inside the all-keys range")
	}
}

// rangeForm is one etcd key and range_end, with the keys of boundsKeys it
// addresses.
type rangeForm struct {
	name     string
	key, end []byte
	want     []string
}

// boundsKeys are the keys the forms below address: an ordinary run, a key of
// 0xff bytes and the longest key of 0xff bytes a client can write.
var boundsKeys = []string{
	"a", "b", "c",
	string([]byte{0xff, 0xff}),
	string(bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength)),
}

var rangeForms = []rangeForm{
	{"single key", []byte("b"), nil, []string{"b"}},
	{"range", []byte("a"), []byte("c"), []string{"a", "b"}},
	{"from key", []byte("b"), []byte{0}, boundsKeys[1:]},
	{"from a 0xff key", []byte{0xff, 0xff}, []byte{0}, boundsKeys[3:]},
	{"all keys", []byte{0}, []byte{0}, boundsKeys},
	{"from a 0x00 key", []byte{0, 'z'}, []byte{0}, boundsKeys},
}

func seedBoundsKeys(t *testing.T, s *txnStack) {
	t.Helper()
	for _, k := range boundsKeys {
		s.put(t, k, "v")
	}
}

func keysOf(resp *pb.RangeResponse) []string {
	out := make([]string, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		out = append(out, string(kv.Key))
	}
	return out
}

func sameKeys(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// TestRangeBounds_RangeAndTxnReadAddressTheSameKeys: every form of key and
// range_end reads the same keys through Range and through a range inside a
// Txn, and a Txn compare over the form holds exactly when every key in it
// satisfies it.
func TestRangeBounds_RangeAndTxnReadAddressTheSameKeys(t *testing.T) {
	s := newTxnStack(t)
	seedBoundsKeys(t, s)
	ctx := context.Background()
	for _, f := range rangeForms {
		t.Run(f.name, func(t *testing.T) {
			got, err := s.kv.Range(ctx, &pb.RangeRequest{Key: f.key, RangeEnd: f.end})
			if err != nil {
				t.Fatalf("Range: %v", err)
			}
			if !sameKeys(keysOf(got), f.want) || got.Count != int64(len(f.want)) {
				t.Fatalf("Range = %d keys (count %d), want %d", len(got.Kvs), got.Count, len(f.want))
			}
			resp := s.txn(t, &pb.TxnRequest{
				// Version 1 is every seeded key's: the compare holds.
				Compare: []*pb.Compare{{Key: f.key, RangeEnd: f.end, Target: pb.Compare_VERSION,
					Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 1}}},
				Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: f.key, RangeEnd: f.end})},
			})
			if !resp.Succeeded {
				t.Fatal("version compare over the form failed, want it to hold")
			}
			read := resp.Responses[0].GetResponseRange()
			if !sameKeys(keysOf(read), f.want) || read.Count != int64(len(f.want)) {
				t.Fatalf("Txn range = %d keys (count %d), want %d", len(read.Kvs), read.Count, len(f.want))
			}
			// Value "x" is no seeded key's: the value compare fails.
			miss := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{{Key: f.key, RangeEnd: f.end,
				Target: pb.Compare_VALUE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Value{Value: []byte("x")}}}})
			if miss.Succeeded {
				t.Fatal("value compare against a value no key holds succeeded")
			}
		})
	}
}

// TestRangeBounds_CompareSpansEveryKeyOfTheRange: a range compare holds only
// when every key of the range satisfies it, and over a range with no key it
// compares as one absent key.
func TestRangeBounds_CompareSpansEveryKeyOfTheRange(t *testing.T) {
	s := newTxnStack(t)
	seedBoundsKeys(t, s)
	s.put(t, "c", "again") // c is at version 2, the rest at 1
	versionIs := func(key, end []byte, v int64) bool {
		return s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{{Key: key, RangeEnd: end,
			Target: pb.Compare_VERSION, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: v}}}}).Succeeded
	}
	if versionIs([]byte{0}, []byte{0}, 1) {
		t.Fatal("version 1 held over all keys with c at version 2")
	}
	if !versionIs([]byte("a"), []byte("c"), 1) {
		t.Fatal("version 1 failed over [a, c), whose keys are all at version 1")
	}
	if !versionIs([]byte("d"), []byte("e"), 0) {
		t.Fatal("version 0 failed over a range with no key")
	}
	value := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{{Key: []byte("d"), RangeEnd: []byte("e"),
		Target: pb.Compare_VALUE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Value{Value: nil}}}})
	if value.Succeeded {
		t.Fatal("value compare over a range with no key succeeded, want it to fail as etcd's does")
	}
}

// TestRangeBounds_DeleteRangeAddressesTheSameKeys: DeleteRange, and a delete
// inside a Txn, remove exactly the keys Range reads for every form.
func TestRangeBounds_DeleteRangeAddressesTheSameKeys(t *testing.T) {
	for _, viaTxn := range []bool{false, true} {
		for _, f := range rangeForms {
			name := f.name
			if viaTxn {
				name += " in a txn"
			}
			t.Run(name, func(t *testing.T) {
				s := newTxnStack(t)
				seedBoundsKeys(t, s)
				req := &pb.DeleteRangeRequest{Key: f.key, RangeEnd: f.end, PrevKv: true}
				var del *pb.DeleteRangeResponse
				if viaTxn {
					del = s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{deleteOp(req)}}).
						Responses[0].GetResponseDeleteRange()
				} else {
					var err error
					if del, err = s.kv.DeleteRange(context.Background(), req); err != nil {
						t.Fatalf("DeleteRange: %v", err)
					}
				}
				if del.Deleted != int64(len(f.want)) || len(del.PrevKvs) != len(f.want) {
					t.Fatalf("deleted %d (%d prev_kvs), want %d", del.Deleted, len(del.PrevKvs), len(f.want))
				}
				gone := make(map[string]bool, len(f.want))
				for _, k := range f.want {
					gone[k] = true
				}
				for _, k := range boundsKeys {
					if live := len(s.get(t, k).Kvs) == 1; live == gone[k] {
						t.Fatalf("key of %d bytes live=%v after the delete, want live=%v", len(k), live, !gone[k])
					}
				}
			})
		}
	}
}

// TestRangeBounds_ZeroNamespaceReservedFloorsAtClientKeys: a store that keeps
// the 0x00 namespace for its own records says so before anything is
// proposed, refuses a put of a key beginning with 0x00, and the all-keys
// range through a Txn reads every key a client can write there, as Range
// reads them, in one proposal.
func TestRangeBounds_ZeroNamespaceReservedFloorsAtClientKeys(t *testing.T) {
	s := newTxnStack(t)
	if !bytes.Equal(s.kv.keyFloor(), clientKeysStart) {
		t.Fatalf("keyFloor = %x, want %x", s.kv.keyFloor(), clientKeysStart)
	}
	seedBoundsKeys(t, s)
	if _, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte{0, 'k'}, Value: []byte("v")}); err == nil {
		t.Fatal("put of a 0x00 key succeeded on a store that keeps that namespace")
	}
	before := s.host.proposals.Load()
	read := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})}})
	if got := read.Responses[0].GetResponseRange(); !sameKeys(keysOf(got), boundsKeys) {
		t.Fatalf("Txn all-keys range = %d keys, want %d", len(got.Kvs), len(boundsKeys))
	}
	if n := s.host.proposals.Load() - before; n != 1 {
		t.Fatalf("all-keys Txn proposed %d times, want 1", n)
	}
}

// TestRangeBounds_DeleteRangeSpanningSQLiteSpace: a DeleteRange whose range
// spans the SQLite key space, in each form, deletes in one entry the keys of
// the range outside that space and no SQLite key; a range wholly inside it
// deletes nothing.
func TestRangeBounds_DeleteRangeSpanningSQLiteSpace(t *testing.T) {
	ctx := context.Background()
	page, err := sqlitevfs.PageKey("app", 1)
	if err != nil {
		t.Fatalf("PageKey: %v", err)
	}
	forms := []struct {
		name     string
		key, end []byte
		want     int64
	}{
		{"range", []byte("r"), []byte("t"), 2},
		{"from key", []byte("r"), []byte{0}, 3},
		{"all keys", []byte{0}, []byte{0}, 4},
	}
	for _, f := range forms {
		t.Run(f.name, func(t *testing.T) {
			s := newTxnStack(t)
			if err := s.kv.mvccSvc.Put(ctx, string(page), []byte("protected")); err != nil {
				t.Fatalf("seed page: %v", err)
			}
			for _, k := range []string{"a", "r", "s", "z"} {
				s.put(t, k, "v")
			}
			before := s.get(t, "a").Header.Revision
			del, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: f.key, RangeEnd: f.end})
			if err != nil {
				t.Fatalf("DeleteRange: %v", err)
			}
			if del.Deleted != f.want {
				t.Fatalf("deleted %d, want %d", del.Deleted, f.want)
			}
			if del.Header.Revision != before+1 {
				t.Fatalf("delete revision %d, want one entry at %d", del.Header.Revision, before+1)
			}
			if got := s.get(t, string(page)); len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "protected" {
				t.Fatalf("SQLite page after the delete = %v, want it unchanged", got.Kvs)
			}
		})
	}
	s := newTxnStack(t)
	if err := s.kv.mvccSvc.Put(ctx, string(page), []byte("protected")); err != nil {
		t.Fatalf("seed page: %v", err)
	}
	_, err = s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("sqlite/"), RangeEnd: []byte{0}})
	if err != nil {
		t.Fatalf("DeleteRange from sqlite/ to the end: %v", err)
	}
	// A range wholly inside the SQLite space leaves every key a database
	// owns in place (service.Op.ExcludeSQLite): it deletes none of them.
	inside, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("sqlite/app"), RangeEnd: []byte("sqlite/apq")})
	if err != nil || inside.Deleted != 0 {
		t.Fatalf("DeleteRange wholly inside the SQLite space = deleted %v, %v; want 0, nil", inside.GetDeleted(), err)
	}
	if got := s.get(t, string(page)); len(got.Kvs) != 1 {
		t.Fatalf("SQLite page deleted: %v", got.Kvs)
	}
}
