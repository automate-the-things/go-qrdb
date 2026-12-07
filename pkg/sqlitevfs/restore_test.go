// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlitevfs

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// pageFailBackend fails every read of a page key of db, and nothing else.
type pageFailBackend struct {
	*MVCCBackend
	prefix []byte
	fail   bool
}

func (b *pageFailBackend) GetAt(ctx context.Context, key []byte, rev int64) ([]byte, bool, error) {
	if b.fail && bytes.HasPrefix(key, b.prefix) {
		return nil, false, errInjected
	}
	return b.MVCCBackend.GetAt(ctx, key, rev)
}

func TestStoreOptimistic(t *testing.T) {
	b := newTestBackend(t)
	if newTestStore(t, b, "app.db").Optimistic() {
		t.Fatal("a default Store reports optimistic")
	}
	s, err := NewStore(b, "app.db", WithOptimistic())
	if err != nil {
		t.Fatalf("NewStore(optimistic): %v", err)
	}
	if !s.Optimistic() {
		t.Fatal("an optimistic Store does not report optimistic")
	}
}

func TestStoreRestoreRefusesNegativeRevisions(t *testing.T) {
	ctx := t.Context()
	s := newTestStore(t, newTestBackend(t), "app.db")
	if _, err := s.RestoreToRevision(ctx, -1); err == nil {
		t.Fatal("RestoreToRevision(-1) succeeded")
	}
	if _, err := s.RestoreToRevisionFrom(ctx, -1, 0); err == nil {
		t.Fatal("RestoreToRevisionFrom(-1, 0) succeeded")
	}
	if _, err := s.RestoreToRevisionFrom(ctx, 0, -1); err == nil {
		t.Fatal("RestoreToRevisionFrom(0, -1) succeeded")
	}
}

// TestStoreRestoreRefusesAFutureRevision pins that a target past the
// backend's head is refused before any read, and writes nothing.
func TestStoreRestoreRefusesAFutureRevision(t *testing.T) {
	ctx := t.Context()
	b := newTestBackend(t)
	s := newTestStore(t, b, "app.db")
	seed(t, s, 0x01)
	before := revOf(t, b)
	if _, err := s.RestoreToRevision(ctx, before+5); err == nil {
		t.Fatal("RestoreToRevision past the head succeeded")
	}
	if _, err := s.RestoreToRevisionFrom(ctx, before+5, before); err == nil {
		t.Fatal("RestoreToRevisionFrom past the head succeeded")
	}
	if revOf(t, b) != before {
		t.Fatal("a refused restore wrote a revision")
	}
}

func TestStoreRestoreBackendErrors(t *testing.T) {
	ctx := t.Context()
	b := &errBackend{MVCCBackend: newTestBackend(t)}
	s := newTestStore(t, b, "app.db")
	target := seed(t, s, 0x01)
	b.failGet = true
	if _, err := s.RestoreToRevision(ctx, target); !errors.Is(err, errInjected) {
		t.Fatalf("RestoreToRevision over a failing read = %v, want errInjected", err)
	}
	if _, err := s.RestoreToRevisionFrom(ctx, target, target); !errors.Is(err, errInjected) {
		t.Fatalf("RestoreToRevisionFrom over a failing read = %v, want errInjected", err)
	}
	b.failGet = false
	b.failKeys = true
	if _, err := s.RestoreToRevision(ctx, target); !errors.Is(err, errInjected) {
		t.Fatalf("RestoreToRevision over a failing stage sweep = %v, want errInjected", err)
	}
	b.failKeys = false
	b.failRevision = true
	if _, err := s.RestoreToRevision(ctx, target); !errors.Is(err, errInjected) {
		t.Fatalf("RestoreToRevision over a failing revision = %v, want errInjected", err)
	}
}

func TestStoreRestoreReserveBusy(t *testing.T) {
	ctx := t.Context()
	b := newTestBackend(t)
	locker := newMemLocker()
	sa := newLockedStore(t, b, locker, "a")
	sb := newLockedStore(t, b, locker, "b")
	target := seed(t, sa, 0x01)
	held := beginReserved(t, sa)
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := sb.RestoreToRevision(ctx, target); !errors.Is(err, ErrBusy) {
		t.Fatalf("RestoreToRevision while another writer holds the lock = %v, want ErrBusy", err)
	}
}

func TestStoreRestoreFromAbsentDatabase(t *testing.T) {
	ctx := t.Context()
	b := newTestBackend(t)
	seed(t, newTestStore(t, b, "other.db"), 0x09)
	observed := revOf(t, b)
	s := newTestStore(t, b, "app.db")
	if got, err := s.RestoreToRevisionFrom(ctx, observed, observed); err != nil || got != observed {
		t.Fatalf("RestoreToRevisionFrom of a never-created database = %d, %v; want %d", got, err, observed)
	}
	seed(t, s, 0x01)
	before := revOf(t, b)
	if _, err := s.RestoreToRevisionFrom(ctx, observed, observed); !errors.Is(err, ErrSnapshotChanged) {
		t.Fatalf("RestoreToRevisionFrom past a create = %v, want ErrSnapshotChanged", err)
	}
	if revOf(t, b) != before {
		t.Fatal("a refused restore wrote a revision")
	}
	ebs := &errBackend{MVCCBackend: b}
	es := newTestStore(t, ebs, "new.db")
	ebs.failRevision = true
	if _, err := es.RestoreToRevisionFrom(ctx, observed, observed); !errors.Is(err, errInjected) {
		t.Fatalf("RestoreToRevisionFrom over a failing revision = %v, want errInjected", err)
	}
}

func TestStoreRestoreImageEdgeCases(t *testing.T) {
	ctx := t.Context()

	t.Run("an absent page restores as zeros", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		txn := begin(t, s)
		if _, err := txn.WriteAt(pageOf(0x03), 2*testPageSize); err != nil {
			t.Fatalf("WriteAt page 3: %v", err)
		}
		target := commit(t, txn)
		txn = begin(t, s)
		writePages(t, txn, 0x01, 0x02, 0x03)
		commit(t, txn)
		if _, err := s.RestoreToRevision(ctx, target); err != nil {
			t.Fatalf("RestoreToRevision: %v", err)
		}
		want := append(make([]byte, 2*testPageSize), pageOf(0x03)...)
		if got := imageAt(t, b, "app.db", revOf(t, b)); !bytes.Equal(got, want) {
			t.Fatal("the restored image does not hold zeros for the absent pages")
		}
	})

	t.Run("a page read failure fails the restore", func(t *testing.T) {
		mb := newTestBackend(t)
		prefix, err := PagePrefix("app.db")
		if err != nil {
			t.Fatalf("PagePrefix: %v", err)
		}
		b := &pageFailBackend{MVCCBackend: mb, prefix: prefix}
		s := newTestStore(t, b, "app.db")
		target := seed(t, s, 0x01)
		txn := begin(t, s)
		writePages(t, txn, 0x02)
		commit(t, txn)
		b.fail = true
		if _, err := s.RestoreToRevision(ctx, target); !errors.Is(err, errInjected) {
			t.Fatalf("RestoreToRevision over a failing page read = %v, want errInjected", err)
		}
	})

	t.Run("a page of the wrong size fails the restore", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		seed(t, s, 0x01)
		key, err := PageKey("app.db", 1)
		if err != nil {
			t.Fatalf("PageKey: %v", err)
		}
		target, err := b.Commit(ctx, nil, map[string][]byte{string(key): []byte("short")}, nil)
		if err != nil {
			t.Fatalf("Commit short page: %v", err)
		}
		if _, err := s.RestoreToRevision(ctx, target); err == nil {
			t.Fatal("RestoreToRevision restored a page of the wrong size")
		}
	})

	t.Run("an emptied database restores empty", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		seed(t, s, 0x01)
		txn := begin(t, s)
		if err := txn.Truncate(0); err != nil {
			t.Fatalf("Truncate(0): %v", err)
		}
		target := commit(t, txn)
		txn = begin(t, s)
		writePages(t, txn, 0x05)
		commit(t, txn)
		if _, err := s.RestoreToRevision(ctx, target); err != nil {
			t.Fatalf("RestoreToRevision: %v", err)
		}
		if got := imageAt(t, b, "app.db", revOf(t, b)); len(got) != 0 {
			t.Fatalf("restored image is %d bytes, want empty", len(got))
		}
	})

	t.Run("a different page size is replaced", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		target := seed(t, s, 0x01)
		txn := begin(t, s)
		if err := txn.Truncate(0); err != nil {
			t.Fatalf("Truncate(0): %v", err)
		}
		commit(t, txn)
		_, m := metaRecordAt(t, b, "app.db", revOf(t, b))
		m.PageSize = 2 * testPageSize
		m.PageCount = 0
		raw, err := m.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary: %v", err)
		}
		key, err := MetaKey("app.db")
		if err != nil {
			t.Fatalf("MetaKey: %v", err)
		}
		if _, err := b.Commit(ctx, nil, map[string][]byte{string(key): raw}, nil); err != nil {
			t.Fatalf("Commit 8 KiB meta: %v", err)
		}
		s = newTestStore(t, b, "app.db")
		if _, err := s.RestoreToRevision(ctx, target); err != nil {
			t.Fatalf("RestoreToRevision: %v", err)
		}
		if got := imageAt(t, b, "app.db", revOf(t, b)); !bytes.Equal(got, pageOf(0x01)) {
			t.Fatal("the restore across a page size change does not read back")
		}
	})
}

// TestStoreImageAt covers the write plan a restore to rev is priced on: the
// meta record plus every page of the image at rev.
func TestStoreImageAt(t *testing.T) {
	ctx := t.Context()

	t.Run("names the meta and every page at rev", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		target := seed(t, s, 0x01, 0x02, 0x03)
		txn := begin(t, s)
		writePages(t, txn, 0x04, 0x05, 0x06, 0x07)
		commit(t, txn)
		plan, err := s.ImageAt(ctx, target)
		if err != nil {
			t.Fatalf("ImageAt: %v", err)
		}
		metaKey, _ := MetaKey("app.db")
		raw, _ := metaRecordAt(t, b, "app.db", target)
		if len(plan) != 4 || plan[0].Key != string(metaKey) || plan[0].Bytes != int64(len(raw)) {
			t.Fatalf("plan = %+v, want the meta (%d bytes) then 3 pages", plan, len(raw))
		}
		for i, ik := range plan[1:] {
			key, _ := PageKey("app.db", uint32(i+1))
			if ik.Key != string(key) || ik.Bytes != testPageSize {
				t.Fatalf("plan[%d] = %+v, want page %d of %d bytes", i+1, ik, i+1, testPageSize)
			}
		}
	})

	t.Run("an absent database prices only the cleared meta", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		plan, err := s.ImageAt(ctx, revOf(t, b))
		if err != nil {
			t.Fatalf("ImageAt: %v", err)
		}
		// The empty meta has no page size yet, so it does not encode and
		// the cleared record is priced at the zero bytes found.
		metaKey, _ := MetaKey("app.db")
		if len(plan) != 1 || plan[0].Key != string(metaKey) || plan[0].Bytes != 0 {
			t.Fatalf("plan = %+v, want one zero-byte meta entry", plan)
		}
	})

	t.Run("a meta read failure fails", func(t *testing.T) {
		mb := newTestBackend(t)
		metaKey, _ := MetaKey("app.db")
		b := &pageFailBackend{MVCCBackend: mb, prefix: metaKey}
		s := newTestStore(t, b, "app.db")
		target := seed(t, s, 0x01)
		b.fail = true
		if _, err := s.ImageAt(ctx, target); !errors.Is(err, errInjected) {
			t.Fatalf("ImageAt over a failing meta read = %v, want errInjected", err)
		}
	})

	t.Run("a corrupt meta fails", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		metaKey, _ := MetaKey("app.db")
		rev, err := b.Commit(ctx, nil, map[string][]byte{string(metaKey): []byte("junk")}, nil)
		if err != nil {
			t.Fatalf("Commit corrupt meta: %v", err)
		}
		if _, err := s.ImageAt(ctx, rev); err == nil {
			t.Fatal("ImageAt accepted a corrupt meta record")
		}
	})
}

// commitForgedMeta writes a well-formed meta record declaring pageCount
// pages (none of which exist) and returns its revision. A plain
// transaction can store such a record, so its page count is
// tenant-controlled.
func commitForgedMeta(t *testing.T, b *MVCCBackend, db string, pageCount uint32) int64 {
	t.Helper()
	metaKey, _ := MetaKey(db)
	raw, err := (&Meta{FormatVersion: FormatVersion, PageSize: 4096, PageCount: pageCount}).MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	rev, err := b.Commit(t.Context(), nil, map[string][]byte{string(metaKey): raw}, nil)
	if err != nil {
		t.Fatalf("Commit forged meta: %v", err)
	}
	return rev
}

// TestStoreRestoreBoundsForgedPageCount: a meta declaring more pages than
// one restore may span is refused with RestoreScopeTooLargeError before a
// plan is allocated or a page enumerated, by ImageAt and by a direct
// restore alike; a meta just under the cap still plans.
func TestStoreRestoreBoundsForgedPageCount(t *testing.T) {
	ctx := t.Context()

	t.Run("a forged huge page count is refused", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		rev := commitForgedMeta(t, b, "app.db", 0xffffffff)
		var tooLarge *service.RestoreScopeTooLargeError
		if _, err := s.ImageAt(ctx, rev); !errors.As(err, &tooLarge) {
			t.Fatalf("ImageAt over a forged page count = %v, want RestoreScopeTooLargeError", err)
		}
		if _, err := s.RestoreToRevision(ctx, rev); !errors.As(err, &tooLarge) {
			t.Fatalf("RestoreToRevision to a forged page count = %v, want RestoreScopeTooLargeError", err)
		}
	})

	t.Run("a forged huge current page count is refused", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		small := commitForgedMeta(t, b, "app.db", 2)
		forged := commitForgedMeta(t, b, "app.db", 0xffffffff)
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		var tooLarge *service.RestoreScopeTooLargeError
		if _, err := s.RestoreToRevision(rctx, small); !errors.As(err, &tooLarge) {
			t.Fatalf("RestoreToRevision over a forged current page count = %v, want RestoreScopeTooLargeError", err)
		}
		cur, err := b.Revision(ctx)
		if err != nil {
			t.Fatalf("Revision: %v", err)
		}
		if cur != forged {
			t.Fatalf("revision after a refused restore = %d, want %d (nothing committed)", cur, forged)
		}
		meta, found, err := s.readMeta(ctx, cur)
		if err != nil || !found || meta.PageCount != 0xffffffff {
			t.Fatalf("meta after a refused restore = %+v found=%v err=%v, want the forged one", meta, found, err)
		}
	})

	t.Run("a page count under the cap plans", func(t *testing.T) {
		b := newTestBackend(t)
		s := newTestStore(t, b, "app.db")
		rev := commitForgedMeta(t, b, "app.db", uint32(service.MaxRestoreKeys-1))
		plan, err := s.ImageAt(ctx, rev)
		if err != nil {
			t.Fatalf("ImageAt: %v", err)
		}
		if len(plan) != service.MaxRestoreKeys {
			t.Fatalf("plan has %d keys, want %d", len(plan), service.MaxRestoreKeys)
		}
	})
}
