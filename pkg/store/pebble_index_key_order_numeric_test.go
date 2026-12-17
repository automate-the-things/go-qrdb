package store

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// catalogRecorded reports whether the store's committed storage holds an
// index-catalog record for by_n.
func catalogRecorded(t *testing.T, s *PebbleStateMachine) bool {
	t.Helper()
	_, closer, err := s.db.Get(index.CatalogKey("by_n"))
	if errors.Is(err, pebble.ErrNotFound) {
		return false
	}
	if err != nil {
		t.Fatalf("catalog read: %v", err)
	}
	_ = closer.Close()
	return true
}

// TestPebbleStateMachine_KeyOrderNumericKeepsOldPath proves the key-order
// flag changes nothing for a numeric definition (go-qrdb#2633): a numeric
// create carrying it backfills from committed storage, as before the flag,
// so a record staged earlier in the same Update is not indexed, and it
// records no definition, so the index does not come back on reopen. A
// value-type change from an ordered text index to numeric of the revised
// form removes the text definition's record; one without the flag keeps the
// key order (indexdef.KeepTextEncoding) and records the numeric definition,
// as the apply before the flag does.
func TestPebbleStateMachine_KeyOrderNumericKeepsOldPath(t *testing.T) {
	numeric := protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, KeyOrderRecord: true}

	t.Run("create", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 1, 0, "7"), keyOrderCreate(2, "n", numeric)})
		got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		if n := len(got.(map[string][][]byte)); n != 0 {
			t.Errorf("numeric create indexed %d terms staged in its own Update, want 0", n)
		}
		if catalogRecorded(t, s) {
			t.Error("numeric create recorded a catalog definition")
		}
		if err := s.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		s = NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = s.Close(context.Background()) }()
		if _, ok := s.indexes["by_n"]; ok {
			t.Error("numeric index restored on reopen")
		}
	})

	t.Run("text to numeric", func(t *testing.T) {
		s := openExtendedStore(t)
		applyExtEntries(t, s, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})})
		if !catalogRecorded(t, s) {
			t.Fatal("ordered text create recorded no catalog definition")
		}
		applyExtEntries(t, s, []sm.Entry{keyOrderCreate(2, "n", numeric)})
		if catalogRecorded(t, s) {
			t.Error("revised numeric rebuild kept the text definition's catalog record")
		}
	})

	t.Run("text to numeric without the flag", func(t *testing.T) {
		s := openExtendedStore(t)
		applyExtEntries(t, s, []sm.Entry{keyOrderCreate(1, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})})
		applyExtEntries(t, s, []sm.Entry{keyOrderCreate(2, "n", protocol.IndexCreateOptions{Numeric: true})})
		v, closer, err := s.db.Get(index.CatalogKey("by_n"))
		if err != nil {
			t.Fatalf("numeric rebuild without the flag left no catalog record: %v", err)
		}
		_, _, opts, err := protocol.DecodeIndexCreateOpts(v)
		_ = closer.Close()
		if err != nil {
			t.Fatalf("DecodeIndexCreateOpts: %v", err)
		}
		if !opts.Numeric || opts.KeyOrderRecord {
			t.Errorf("catalog record %+v, want the numeric definition without KeyOrderRecord", opts)
		}
	})
}

// TestPebbleStateMachine_KeyOrderRescopeChecksApplyBatch proves a
// value-ordered unique rescope checks the view its backfill reads
// (go-qrdb#2633): a duplicate staged by an earlier put of the same Update
// refuses the rescope, as it does on a member that applied the puts in
// their own Updates.
func TestPebbleStateMachine_KeyOrderRescopeChecksApplyBatch(t *testing.T) {
	narrow := protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true, KeyPrefix: "doc/0"}
	wide := protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/"}
	entries := func(t *testing.T) []sm.Entry {
		return []sm.Entry{keyOrderPut(t, 2, 0, "x"), keyOrderPut(t, 3, 1, "x"), keyOrderCreate(4, "n", wide)}
	}
	want := engine.RescopeConflictResult("by_n").Data

	together := openExtendedStore(t)
	applyExtEntries(t, together, []sm.Entry{keyOrderCreate(1, "n", narrow)})
	results := applyExtEntries(t, together, entries(t))
	if got := results[len(results)-1].Data; !bytes.Equal(got, want) {
		t.Errorf("puts and rescope in one Update: result %q, want the rescope conflict", got)
	}

	apart := openExtendedStore(t)
	applyExtEntries(t, apart, []sm.Entry{keyOrderCreate(1, "n", narrow)})
	var last []sm.Result
	for _, e := range entries(t) {
		last = applyExtEntries(t, apart, []sm.Entry{e})
	}
	if got := last[0].Data; !bytes.Equal(got, want) {
		t.Errorf("puts and rescope in separate Updates: result %q, want the rescope conflict", got)
	}
}
