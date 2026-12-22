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
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

const testOwnerNS = "t1/db1/"

// rebindTo maps lease 7 to 42 and every other lease to no lease.
func rebindTo(old int64) int64 {
	if old == 7 {
		return 42
	}
	return 0
}

func TestRenameStoredLeaseOwner_RenamesEveryStoredKind(t *testing.T) {
	oldName := service.LeaseOwnerKey(testOwnerNS, 7)
	newName := service.LeaseOwnerKey(testOwnerNS, 42)
	cases := []struct {
		name   string
		stored []byte
		want   []byte
	}{
		{"meta", mvcc.EncodeMetaKey(oldName), mvcc.EncodeMetaKey(newName)},
		{"data", mvcc.EncodeDataKey(oldName, 9), mvcc.EncodeDataKey(newName, 9)},
		{"rev-index", mvcc.EncodeRevIndexKey(9, oldName), mvcc.EncodeRevIndexKey(9, newName)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			renamed, owner, live, err := RenameStoredLeaseOwner(tc.stored, rebindTo)
			if err != nil {
				t.Fatalf("RenameStoredLeaseOwner: %v", err)
			}
			if !owner || !live {
				t.Fatalf("owner, live = %v, %v; want true, true", owner, live)
			}
			if !bytes.Equal(renamed, tc.want) {
				t.Fatalf("renamed = %q, want %q", renamed, tc.want)
			}
		})
	}
}

func TestRenameStoredLeaseOwner_LeavesOtherRecordsAlone(t *testing.T) {
	cases := []struct {
		name   string
		stored []byte
	}{
		{"user data", mvcc.EncodeDataKey([]byte("db1/a"), 3)},
		{"revision counter", mvcc.RevisionKey()},
		{"raw record", []byte("db1/index/a")},
		{"owner prefix without an id", mvcc.EncodeMetaKey([]byte(service.LeaseOwnerKeyPrefix + "t1/db1/x"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			renamed, owner, live, err := RenameStoredLeaseOwner(tc.stored, rebindTo)
			if err != nil || owner || live || renamed != nil {
				t.Fatalf("RenameStoredLeaseOwner = %q, %v, %v, %v; want nil, false, false, nil", renamed, owner, live, err)
			}
		})
	}
}

func TestRenameStoredLeaseOwner_DropsARecordOfALeaseNotRestored(t *testing.T) {
	stored := mvcc.EncodeDataKey(service.LeaseOwnerKey(testOwnerNS, 8), 4)
	renamed, owner, live, err := RenameStoredLeaseOwner(stored, rebindTo)
	if err != nil || !owner || live || renamed != nil {
		t.Fatalf("RenameStoredLeaseOwner = %q, %v, %v, %v; want nil, true, false, nil", renamed, owner, live, err)
	}
}

func TestRenameStoredLeaseOwner_RefusesAnUnknownStoredKind(t *testing.T) {
	// An ownership record written raw, beside the MVCC engine, has no
	// data, meta or revision-index form to rename.
	stored := service.LeaseOwnerKey(testOwnerNS, 7)
	renamed, owner, live, err := RenameStoredLeaseOwner(stored, rebindTo)
	if err == nil {
		t.Fatal("RenameStoredLeaseOwner renamed a raw ownership record")
	}
	if !owner || live || renamed != nil {
		t.Fatalf("RenameStoredLeaseOwner = %q, %v, %v; want nil, true, false", renamed, owner, live)
	}
}

func TestMVCCStateMachine_ImportStoredRecordsLeavesOutOwnersOfLeasesNotCarried(t *testing.T) {
	ctx := context.Background()
	src := newTestMVCCStateMachine(t)
	applyMVCCEntries(t, src, []sm.Entry{mvccPutEntry(1, []byte("db1/a"), []byte("v1"), 0)})
	recs, err := src.StoredRecords(ctx, selectsPrefix("db1/"))
	if err != nil {
		t.Fatalf("StoredRecords: %v", err)
	}
	// The records carry no lease 7, so its ownership record follows it to
	// no lease and the import must not write it under its old name.
	owner := service.LeaseOwnerKey(testOwnerNS, 7)
	recs = append(recs,
		StoredRecord{Key: mvcc.EncodeDataKey(owner, 1), Value: []byte("owner")},
		StoredRecord{Key: mvcc.EncodeRevIndexKey(1, owner), Value: []byte("owner")},
	)

	dst := newTestMVCCStateMachine(t)
	if err := dst.ImportStoredRecords(ctx, recs); err != nil {
		t.Fatalf("ImportStoredRecords: %v", err)
	}
	val, err := dst.Lookup(ctx, service.MVCCGetQuery{Key: []byte("db1/a")})
	if err != nil {
		t.Fatalf("Lookup db1/a: %v", err)
	}
	if kv, ok := val.(*service.KeyValue); !ok || string(kv.Value) != "v1" {
		t.Fatalf("db1/a after import = %#v, want v1", val)
	}
	owners, err := dst.StoredRecords(ctx, selectsPrefix(service.LeaseOwnerKeyPrefix))
	if err != nil {
		t.Fatalf("StoredRecords owners: %v", err)
	}
	if len(owners) != 0 {
		t.Fatalf("import wrote %d ownership records of a lease it does not carry", len(owners))
	}
}

func TestMVCCStateMachine_ImportStoredRecordsRenamesOwnersOfCarriedLeases(t *testing.T) {
	ctx := context.Background()
	src, _ := newTestMVCCWithLessor(t)
	res := applyMVCCEntries(t, src, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(300))}})
	old := int64(res[0].Value)
	oldName := service.LeaseOwnerKey(testOwnerNS, old)
	applyMVCCEntries(t, src, []sm.Entry{
		mvccPutEntry(2, oldName, []byte("owner"), old),
		mvccPutEntry(3, []byte("db1/a"), []byte("v1"), 0),
	})
	selects := func(key []byte) bool {
		return bytes.HasPrefix(key, []byte(service.LeaseOwnerKeyPrefix)) || bytes.HasPrefix(key, []byte("db1/"))
	}
	recs, err := src.StoredRecords(ctx, func(stored []byte) bool {
		key, ok := mvcc.StoredSelectionKey(stored)
		return ok && !lease.IsTableKey(stored) && selects(key)
	})
	if err != nil {
		t.Fatalf("StoredRecords: %v", err)
	}
	// The lease table's records of the selected keys' leases, as a restore
	// selects them.
	table, err := src.StoredRecords(ctx, lease.IsTableKey)
	if err != nil {
		t.Fatalf("StoredRecords lease table: %v", err)
	}
	all := make([]lease.Record, 0, len(table))
	for _, r := range table {
		all = append(all, lease.Record{Key: r.Key, Value: r.Value})
	}
	carried := lease.SelectRecords(all, selects)
	if len(carried) == 0 {
		t.Fatal("the source's lease table carries no record of the ownership record's lease")
	}
	for _, r := range carried {
		recs = append(recs, StoredRecord{Key: r.Key, Value: r.Value})
	}

	// The target holds a lease of the same id for keys of its own, so the
	// carried lease must take a new id and its ownership record the name
	// that id gives it.
	dst, _ := newTestMVCCWithLessor(t)
	own := applyMVCCEntries(t, dst, []sm.Entry{{Index: 1, Cmd: mustEncode(protocol.EncodeLeaseGrant(300))}})
	if int64(own[0].Value) != old {
		t.Fatalf("target's first lease = %d, want the source's id %d", own[0].Value, old)
	}
	if err := dst.ImportStoredRecords(ctx, recs); err != nil {
		t.Fatalf("ImportStoredRecords: %v", err)
	}

	var knf *mvcc.KeyNotFoundError
	if _, err := dst.Lookup(ctx, service.MVCCGetQuery{Key: oldName}); !errors.As(err, &knf) {
		t.Fatalf("Lookup of the old ownership name = %v; want KeyNotFoundError", err)
	}
	owners, err := dst.StoredRecords(ctx, selectsPrefix(service.LeaseOwnerKeyPrefix))
	if err != nil || len(owners) == 0 {
		t.Fatalf("ownership records after import = %d, %v; want the renamed record", len(owners), err)
	}
	key, _ := mvcc.StoredSelectionKey(owners[0].Key)
	ns, nid, ok := service.LeaseOwnerID(key)
	if !ok || ns != testOwnerNS || nid == old {
		t.Fatalf("imported ownership record %q = %q, %d, %v; want %q under a new id", key, ns, nid, ok, testOwnerNS)
	}
	val, err := dst.Lookup(ctx, service.MVCCGetQuery{Key: key})
	if err != nil {
		t.Fatalf("Lookup renamed ownership record: %v", err)
	}
	kv, isKV := val.(*service.KeyValue)
	if !isKV || string(kv.Value) != "owner" || kv.LeaseID != nid {
		t.Fatalf("renamed ownership record = %#v, want value owner bound to lease %d", val, nid)
	}
}
