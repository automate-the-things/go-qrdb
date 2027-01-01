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

package server

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// extMetaKey is the meta record key of db.
func extMetaKey(t *testing.T, db string) []byte {
	t.Helper()
	key, err := sqlitevfs.MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey(%s): %v", db, err)
	}
	return key
}

// liveMetas counts which of dbs have a live meta record.
func liveMetas(t *testing.T, w *wiringStore, dbs ...string) int64 {
	t.Helper()
	rev, err := w.backend.Revision(t.Context())
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	var n int64
	for _, db := range dbs {
		_, found, err := w.backend.GetAt(t.Context(), extMetaKey(t, db), rev)
		if err != nil {
			t.Fatalf("GetAt meta %s: %v", db, err)
		}
		if found {
			n++
		}
	}
	return n
}

func wantUncountedRefusal(t *testing.T, what string, resp *service.TransactionResponse, err error) {
	t.Helper()
	var rejected *service.CommandRejectedError
	if !errors.As(err, &rejected) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("%s = %+v, %v; want a not-stored service.CommandRejectedError", what, resp, err)
	}
}

// TestSQLiteAdmitTxn_NestedMetaWriteIsRefused: a nested transaction writing a
// database's meta record, in either nested branch and at any depth, is refused
// at the gate, so a tenant whose quota is spent cannot create a database
// through a nested branch the gate never admitted, reserved or counted.
func TestSQLiteAdmitTxn_NestedMetaWriteIsRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 1}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			if err := createDatabase(t, w, 0x11); err != nil {
				t.Fatalf("create: %v", err)
			}
			put := []service.Op{{Type: service.OpPut, Key: extMetaKey(t, "other.db"), Value: []byte("raw")}}
			del := []service.Op{{Type: service.OpDelete, Key: extMetaKey(t, wiringDB)}}
			stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
			nested := func(compares []service.Compare, success, failure []service.Op) []service.Op {
				return []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Compares: compares, Success: success, Failure: failure}}}
			}
			cases := map[string][]service.Op{
				"success put": nested(nil, put, nil),
				"failure put": nested(stale, nil, put),
				"deep put":    nested(nil, nested(nil, put, nil), nil),
				"delete":      nested(nil, del, nil),
			}
			for what, ops := range cases {
				resp, err := svcs.Transaction.Execute(t.Context(), nil, ops, nil)
				wantUncountedRefusal(t, "nested "+what, resp, err)
				if live := liveMetas(t, w, wiringDB, "other.db"); live != 1 {
					t.Fatalf("after the refused nested %s: %d live databases, want 1", what, live)
				}
				if usage, _ := fakes.counts(); usage != 1 {
					t.Fatalf("after the refused nested %s: usage %d, want 1", what, usage)
				}
			}
			// A nested transaction outside the SQLite keyspace is not refused.
			plain := nested(nil, []service.Op{{Type: service.OpPut, Key: []byte("plain"), Value: []byte("v")}}, nil)
			if _, err := svcs.Transaction.Execute(t.Context(), nil, plain, nil); err != nil {
				t.Fatalf("nested put outside the SQLite keyspace: %v", err)
			}
		})
	}
}

// TestSQLiteAdmitTxn_RangedDeleteOverMetaIsRefused: a delete with a range end
// overlapping the SQLite keyspace would drop every database whose meta record
// is in the range while record counts at most the one op.Key names. It is
// refused, so sqlite_databases usage stays equal to the live databases.
func TestSQLiteAdmitTxn_RangedDeleteOverMetaIsRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			dbs := []string{"a.db", "b.db"}
			creates := make([]service.Op, 0, len(dbs))
			for _, db := range dbs {
				creates = append(creates, service.Op{Type: service.OpPut, Key: extMetaKey(t, db), Value: []byte("raw")})
			}
			if _, err := svcs.Transaction.Execute(t.Context(), nil, creates, nil); err != nil {
				t.Fatalf("create %v: %v", dbs, err)
			}
			if usage, _ := fakes.counts(); usage != 2 {
				t.Fatalf("usage after creating %v = %d, want 2", dbs, usage)
			}
			ranges := map[string]service.Op{
				"over both metas": {Type: service.OpDelete, Key: extMetaKey(t, "a.db"), RangeEnd: append(extMetaKey(t, "b.db"), 0)},
				"from below":      {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("z")},
				"to the end":      {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte{0}},
			}
			for what, op := range ranges {
				resp, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{op}, nil)
				wantUncountedRefusal(t, "ranged delete "+what, resp, err)
				live := liveMetas(t, w, dbs...)
				if usage, _ := fakes.counts(); usage != live || live != 2 {
					t.Fatalf("after the ranged delete %s: usage %d, live databases %d, want 2 and 2", what, usage, live)
				}
			}
			// A ranged delete clear of the SQLite keyspace is not refused.
			outside := service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")}
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{outside}, nil); err != nil {
				t.Fatalf("ranged delete outside the SQLite keyspace: %v", err)
			}
			// A ranged delete that excludes SQLite (an etcd all-keys
			// delete) is not refused: it removes the ordinary keys and
			// leaves every database's keys, so nothing changes the count.
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v")}}, nil); err != nil {
				t.Fatalf("put k: %v", err)
			}
			for what, op := range map[string]service.Op{
				"from below": {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("z"), ExcludeSQLite: true},
				"to the end": {Type: service.OpDelete, Key: []byte{1}, RangeEnd: []byte{0}, OpenEnd: true, ExcludeSQLite: true},
			} {
				if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{op}, nil); err != nil {
					t.Fatalf("ranged delete %s excluding SQLite: %v", what, err)
				}
				live := liveMetas(t, w, dbs...)
				if usage, _ := fakes.counts(); usage != 2 || live != 2 {
					t.Fatalf("after the ranged delete %s excluding SQLite: usage %d, live databases %d, want 2 and 2", what, usage, live)
				}
			}
			got, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{{Type: service.OpGet, Key: []byte("k")}}, nil)
			if err != nil || len(got.Responses[0].Kvs) != 0 {
				t.Fatalf("k after the deletes excluding SQLite: %+v, %v; want it removed", got, err)
			}
		})
	}
}

// An SQLite-excluding ranged delete whose lower bound is a live meta key
// removes an ordinary key (Deleted > 0) and leaves the database in place, so
// the tenant's sqlite_databases usage stays as it was.
func TestSQLiteAdmitTxn_ExcludingDeleteFromLiveMetaKeepsUsage(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			meta := extMetaKey(t, "a.db")
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{
				{Type: service.OpPut, Key: meta, Value: []byte("raw")},
				{Type: service.OpPut, Key: []byte("t"), Value: []byte("v")},
			}, nil); err != nil {
				t.Fatalf("create a.db and t: %v", err)
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after creating a.db = %d, want 1", usage)
			}
			del := service.Op{Type: service.OpDelete, Key: meta, RangeEnd: []byte("z"), ExcludeSQLite: true}
			resp, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{del}, nil)
			if err != nil {
				t.Fatalf("ranged delete from the live meta key excluding SQLite: %v", err)
			}
			if resp.Responses[0].Deleted == 0 {
				t.Fatalf("ranged delete removed nothing: %+v", resp.Responses[0])
			}
			if usage, _ := fakes.counts(); usage != 1 || liveMetas(t, w, "a.db") != 1 {
				t.Fatalf("after the delete: usage %d, live %d; want 1 and 1", usage, liveMetas(t, w, "a.db"))
			}
		})
	}
}

// TestWritesSQLite pins the overlap test against the VFS's key layout.
func TestWritesSQLite(t *testing.T) {
	meta := extMetaKey(t, "app.db")
	cases := []struct {
		name string
		op   service.Op
		want bool
	}{
		{"meta put", service.Op{Type: service.OpPut, Key: meta}, true},
		{"plain put", service.Op{Type: service.OpPut, Key: []byte("plain")}, false},
		{"put past the root", service.Op{Type: service.OpPut, Key: []byte("sqlite0")}, false},
		{"meta delete", service.Op{Type: service.OpDelete, Key: meta}, true},
		{"range into the root", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("sqlite/a")}, true},
		{"range ending at the root", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("sqlite/")}, false},
		{"range past the root", service.Op{Type: service.OpDelete, Key: []byte("sqlite0"), RangeEnd: []byte("z")}, false},
		{"range to the end", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte{0}}, true},
		{"range to the end from past the root", service.Op{Type: service.OpDelete, Key: []byte("t"), RangeEnd: []byte{0}}, false},
		{"inverted range below the root", service.Op{Type: service.OpDelete, Key: []byte("b"), RangeEnd: []byte("a")}, false},
	}
	for _, c := range cases {
		if got := writesSQLite(c.op); got != c.want {
			t.Errorf("%s: writesSQLite = %v, want %v", c.name, got, c.want)
		}
	}
}
