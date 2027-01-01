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

package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// errIndexFault is the error faultIndex returns from every mutation.
var errIndexFault = errors.New("store test: index write fault")

// faultIndex is an index.Index whose every mutation fails, so the apply
// paths' index-maintenance error branches can be driven deterministically.
type faultIndex struct{}

var _ index.Index = faultIndex{}

func (faultIndex) Put([]byte, []byte) error                         { return errIndexFault }
func (faultIndex) Get([]byte) ([][]byte, error)                     { return nil, nil }
func (faultIndex) Delete([]byte, []byte) error                      { return errIndexFault }
func (faultIndex) Scan([]byte, []byte) (map[string][][]byte, error) { return nil, nil }
func (faultIndex) GetAll() ([][]byte, error)                        { return nil, nil }
func (faultIndex) Clear() error                                     { return nil }
func (faultIndex) Close() error                                     { return nil }

// openIndexFaultStore opens a store with index by_status over "status",
// seeds user/1 with an indexed value, then swaps the real index for a
// faultIndex so the next index mutation fails.
func openIndexFaultStore(t *testing.T) *PebbleStateMachine {
	t.Helper()
	s := openExtendedStore(t)
	applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(protocol.EncodeIndexCreateOpts("by_status", "status", protocol.IndexCreateOptions{}))},
		{Index: 2, Cmd: mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"active"}`)))},
	})
	built, ok := s.indexes["by_status"]
	if !ok {
		t.Fatal("index by_status was not created")
	}
	if err := built.Close(); err != nil {
		t.Fatalf("closing the real index: %v", err)
	}
	s.indexes["by_status"] = faultIndex{}
	return s
}

// An index mutation that fails fails the entry on every write path, and the
// entry's write does not land: the stored value is still the seeded one.
func TestPebbleStateMachine_IndexFaultFailsTheEntry(t *testing.T) {
	cases := []struct {
		name string
		cmd  []byte
	}{
		{"put over an indexed value", mustEncode(kv.EncodePut([]byte("user/1"), []byte(`{"status":"retired"}`)))},
		{"put of a new indexed value", mustEncode(kv.EncodePut([]byte("user/2"), []byte(`{"status":"active"}`)))},
		{"delete of an indexed value", mustEncode(kv.EncodeDelete([]byte("user/1")))},
		{"matching compare-and-delete", mustEncode(protocol.EncodeCompareAndDelete([]byte("user/1"), []byte(`{"status":"active"}`)))},
		{"batch put", mustEncode(protocol.EncodeBatch([][]byte{
			mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte("user/1"), []byte(`{"status":"retired"}`), nil, 0)),
		}))},
		{"batch delete", mustEncode(protocol.EncodeBatch([][]byte{
			mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte("user/1"), nil, nil, 0)),
		}))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := openIndexFaultStore(t)
			err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: tc.cmd}}, make([]sm.Result, 1))
			if !errors.Is(err, errIndexFault) {
				t.Fatalf("Update = %v, want the index fault propagated", err)
			}
			got, closer, gerr := s.db.Get([]byte("user/1"))
			if gerr != nil {
				t.Fatalf("Get(user/1) after the failed entry: %v", gerr)
			}
			value := string(got)
			_ = closer.Close()
			if value != `{"status":"active"}` {
				t.Fatalf("user/1 = %q after the failed entry, want the seeded value", value)
			}
		})
	}
}

// unreadableUniqueIndex is a unique index whose lookups fail.
type unreadableUniqueIndex struct{ faultIndex }

func (unreadableUniqueIndex) IsUnique() bool               { return true }
func (unreadableUniqueIndex) Get([]byte) ([][]byte, error) { return nil, errIndexFault }

// A fault met by the op-order check of a batch or a transaction, or by the
// removal of the entry a value that is no JSON object releases, fails the
// update: it is neither answered as a conflict nor passed over.
func TestPebbleStateMachine_OrderedOpSet_IndexFaultFailsTheEntry(t *testing.T) {
	const flags = protocol.CmdFlagOrderedUnique | protocol.CmdFlagPebbleOrderedUnique
	for name, tc := range map[string]struct {
		idx index.Index
		op  []byte
	}{
		"lookup of the check": {unreadableUniqueIndex{}, putOp("user/2", `{"status":"active"}`)},
		"release by non-JSON": {faultIndex{}, putOp("user/1", "not json")},
	} {
		for command, cmd := range map[string][]byte{
			"batch":       mustEncode(protocol.EncodeBatchFlags([][]byte{tc.op}, flags)),
			"transaction": mustEncode(protocol.EncodeTransactionFlags(nil, [][]byte{tc.op}, nil, flags)),
		} {
			t.Run(name+"/"+command, func(t *testing.T) {
				s := openIndexFaultStore(t)
				s.indexes["by_status"] = tc.idx
				err := s.Update(context.Background(), []sm.Entry{{Index: 3, Cmd: cmd}}, make([]sm.Result, 1))
				if !errors.Is(err, errIndexFault) {
					t.Fatalf("Update = %v, want the index fault propagated", err)
				}
				requireValue(t, s, "user/1", `{"status":"active"}`)
				requireValue(t, s, "user/2", "")
			})
		}
	}
}

// pebbleExecuteOp refuses an opcode it does not execute with a typed error,
// whatever validated the batch before it.
func TestPebbleExecuteOp_RefusesAnUnknownOpcode(t *testing.T) {
	for _, op := range []byte{0, 0xFF} {
		s := openExtendedStore(t)
		batch := s.db.NewIndexedBatch()
		_, err := pebbleExecuteOp(s, batch, protocol.DecodedOp{Type: op, Key: []byte("k")}, false)
		_ = batch.Close()
		var unknown *protocol.UnknownOpError
		if !errors.As(err, &unknown) || unknown.Op != op {
			t.Fatalf("pebbleExecuteOp(op %#x) = %v, want *protocol.UnknownOpError naming it", op, err)
		}
	}
}

// A malformed compare-and-delete payload is refused with the decoder's error
// before anything is read or written.
func TestPebbleHandleCompareAndDelete_RefusesAMalformedPayload(t *testing.T) {
	for _, payload := range [][]byte{nil, {0xFF}} {
		s := openExtendedStore(t)
		batch := s.db.NewIndexedBatch()
		_, notifs, err := pebbleHandleCompareAndDelete(s, batch, payload)
		_ = batch.Close()
		if err == nil {
			t.Fatalf("payload %x: want a decode error", payload)
		}
		if notifs != nil {
			t.Fatalf("payload %x: notifications %v on a refused payload", payload, notifs)
		}
	}
}

// A reopened state machine whose audit chain head is malformed refuses to
// open, releases the database, and names the corruption.
func TestPebbleStateMachine_Open_RefusesACorruptAuditHead(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	if err := db.Set([]byte(vlog.TablePrefix+"h/tenant-a"), []byte{0x01}, pebble.Sync); err != nil {
		t.Fatalf("seeding a malformed head: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("pebble Close: %v", err)
	}

	s := NewPebbleStateMachine(nil)
	s.SetLogs(vlog.NewChain())
	_, err = s.Open(context.Background(), dir, nil)
	var openErr *OpenError
	if !errors.As(err, &openErr) || openErr.Dir != dir {
		t.Fatalf("Open = %v, want *OpenError for %s", err, dir)
	}
	var corrupt *vlog.CorruptTableError
	if !errors.As(err, &corrupt) {
		t.Fatalf("Open = %v, want it to wrap *vlog.CorruptTableError", err)
	}
	if s.db != nil {
		t.Fatal("a refused Open left the database attached")
	}

	// The database was released: it opens again.
	db, err = pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatalf("reopening after a refused Open: %v", err)
	}
	_ = db.Close()
}
