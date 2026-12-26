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

package audit

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// This file is the audit-replicated review's N7: fault-injection coverage
// for Query, the Chain method here that reads storage. Restore's own fault
// coverage moved with it to pkg/vlog (log_fault_test.go), and Prune reads
// nothing from storage at all after B1's fix (see pkg/vlog's Prune doc
// comment), so there is no iterator for a fault to inject into -- the fix
// itself is what makes that case unreachable, not an oversight.

// memoryStorageWithRawKey returns a memory.Storage with exactly one raw key
// set directly (bypassing Chain entirely), for tests that need a
// deliberately malformed record already on disk.
func memoryStorageWithRawKey(t *testing.T, key, value []byte) storage.Storage {
	t.Helper()
	stg := memory.NewStorage()
	if err := stg.Set(key, value); err != nil {
		t.Fatalf("Set(%q): %v", key, err)
	}
	return stg
}

// errStorageFault is the sentinel every fault below wraps, so tests can
// assert errors.Is(err, errStorageFault) in addition to the wrapping type.
var errStorageFault = errors.New("storage fault injected by test")

// errIterator is a storage.Iterator that reports no entries and a fixed
// error from Error(), simulating a backend whose range scan fails outright
// (a disk read error, a closed snapshot) rather than returning corrupt data.
type errIterator struct{ err error }

func (errIterator) SeekToFirst() bool { return false }
func (errIterator) SeekToLast() bool  { return false }
func (errIterator) Seek([]byte) bool  { return false }
func (errIterator) Next() bool        { return false }
func (errIterator) Prev() bool        { return false }
func (errIterator) Valid() bool       { return false }
func (errIterator) Key() []byte       { return nil }
func (errIterator) Value() []byte     { return nil }
func (it errIterator) Error() error   { return it.err }
func (errIterator) Close() error      { return nil }

// errReader is a storage.Reader every iterator of which fails with err.
type errReader struct{ err error }

func (r errReader) Get([]byte) ([]byte, error) { return nil, r.err }
func (r errReader) NewIterator(*storage.IteratorOptions) storage.Iterator {
	return errIterator{err: r.err}
}

// TestChain_Query_IteratorError covers Query's event-range iterator
// reporting a fault.
func TestChain_Query_IteratorError(t *testing.T) {
	c := NewChain()
	_, err := c.Query(errReader{err: errStorageFault}, "acme", Filter{Limit: 10})
	var tre *vlog.TableReadError
	if !errors.As(err, &tre) || !errors.Is(err, errStorageFault) {
		t.Fatalf("Query() err = %v, want *TableReadError wrapping %v", err, errStorageFault)
	}
}

// TestChain_Query_CorruptEventRecord covers an event record present but not
// valid AuditEvent JSON: Query must refuse with *CorruptTableError rather
// than returning a zero-value event or panicking.
func TestChain_Query_CorruptEventRecord(t *testing.T) {
	stg := memoryStorageWithRawKey(t, vlog.EventKey("acme", 1), []byte("not json"))
	c := NewChain()
	_, err := c.Query(stg, "acme", Filter{Limit: 10})
	var cte *vlog.CorruptTableError
	if !errors.As(err, &cte) {
		t.Fatalf("Query() err = %v, want *CorruptTableError", err)
	}
	if cte.Key != string(vlog.EventKey("acme", 1)) {
		t.Errorf("CorruptTableError.Key = %q, want %q", cte.Key, vlog.EventKey("acme", 1))
	}
}
