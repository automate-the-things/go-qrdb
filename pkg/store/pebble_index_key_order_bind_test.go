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

package store

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_SnapshotWithdrawsDroppedEarlierFormIndex
// (go-qrdb#2633): a store holding by_n from a create without
// KeyOrderRecord that recorded its definition -- an ordered text index, or a
// numeric one -- restored from that record, recovers from a snapshot taken
// after by_n was dropped. The
// index is withdrawn: it answers no query, is not listed, and a later write
// adds no entry under its name.
func TestPebbleStateMachine_SnapshotWithdrawsDroppedEarlierFormIndex(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts protocol.IndexCreateOptions
	}{
		{"ordered text", protocol.IndexCreateOptions{KeyOrder: true, Catalog: true}},
		{"numeric", protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, Catalog: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := openExtendedStore(t)
			dst := openExtendedStore(t)
			entries := append(keyOrderPuts(t, 1), keyOrderCreate(uint64(len(keyOrderStoreValues))+1, "n", tc.opts))
			for _, s := range []*PebbleStateMachine{src, dst} {
				applyExtEntries(t, s, entries)
				if !catalogRecorded(t, s) {
					t.Fatal("the create recorded no catalog definition")
				}
			}
			// dst serves by_n as restored from the record, as a store of the
			// previous release that recovered from a snapshot does.
			snapshotInto(t, src, dst)
			if _, ok := dst.indexes["by_n"]; !ok {
				t.Fatal("the recovered store serves no by_n")
			}
			next := uint64(len(entries)) + 1
			applyExtEntries(t, src, []sm.Entry{{Index: next, Cmd: mustEncode(protocol.EncodeIndexDrop("by_n"))}})

			snapshotInto(t, src, dst)

			var notFound *index.NotFoundError
			if _, err := dst.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"}); !errors.As(err, &notFound) {
				t.Errorf("scan of the dropped index after recovery: err = %v, want index.NotFoundError", err)
			}
			names, err := dst.Lookup(context.Background(), index.IndexListRequest{})
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			if slices.Contains(names.([]string), "by_n") {
				t.Errorf("the dropped index is listed after recovery: %v", names)
			}
			applyExtEntries(t, dst, []sm.Entry{keyOrderPut(t, next+1, 0, "7")})
			probe, err := pebbleindex.NewWithConfig(dst.db, "by_n", pebbleIndexConfig("by_n", tc.opts))
			if err != nil {
				t.Fatalf("probe: %v", err)
			}
			keys, err := probe.GetAll()
			if err != nil {
				t.Fatalf("probe GetAll: %v", err)
			}
			if len(keys) != 0 {
				t.Errorf("a write after recovery added entries under the dropped index: %q", keys)
			}
		})
	}
}

// TestPebbleStateMachine_RecreateOfBoundIndexStaysInBatch (go-qrdb#2633): a
// value-ordered text create of the revised form binds by_n to the apply
// batch, and a numeric re-create of by_n follows it. Applied in one Update
// or in two, the numeric index answers the same scan and holds no entry the
// text build staged.
func TestPebbleStateMachine_RecreateOfBoundIndexStaysInBatch(t *testing.T) {
	text := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true}
	for _, tc := range []struct {
		name    string
		numeric protocol.IndexCreateOptions
	}{
		{"numeric re-create without the flag", protocol.IndexCreateOptions{Numeric: true}},
		{"numeric re-create of the revised form", protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, KeyOrderRecord: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			puts := []sm.Entry{keyOrderPut(t, 1, 0, "a"), keyOrderPut(t, 2, 1, "7"), keyOrderPut(t, 3, 2, "12")}
			creates := []sm.Entry{keyOrderCreate(4, "n", text), keyOrderCreate(5, "n", tc.numeric)}

			together := openExtendedStore(t)
			applyExtEntries(t, together, puts)
			applyExtEntries(t, together, creates)

			apart := openExtendedStore(t)
			applyExtEntries(t, apart, puts)
			for _, e := range creates {
				applyExtEntries(t, apart, []sm.Entry{e})
			}

			var scans []map[string][][]byte
			for _, s := range []*PebbleStateMachine{together, apart} {
				got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"})
				if err != nil {
					t.Fatalf("scan: %v", err)
				}
				scans = append(scans, got.(map[string][][]byte))
				all, err := s.indexes["by_n"].GetAll()
				if err != nil {
					t.Fatalf("GetAll: %v", err)
				}
				if want := [][]byte{[]byte("doc/1"), []byte("doc/2")}; !slices.EqualFunc(all, want, func(a, b []byte) bool { return string(a) == string(b) }) {
					t.Errorf("numeric index holds entries for %q, want only the numeric records %q", all, want)
				}
			}
			if len(scans[0]) != 2 {
				t.Errorf("one Update: scan = %q, want the two numeric values", scans[0])
			}
			if !maps.EqualFunc(scans[0], scans[1], func(a, b [][]byte) bool {
				return slices.EqualFunc(a, b, func(x, y []byte) bool { return string(x) == string(y) })
			}) {
				t.Errorf("one Update scans %q, two Updates scan %q", scans[0], scans[1])
			}
		})
	}
}
