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

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// sqliteStoredBytes returns the bytes stored under database db's keys, read
// through the tenant's MVCC service.
func sqliteStoredBytes(t *testing.T, mvcc service.MVCCKVServicer, db string) int64 {
	t.Helper()
	meta, err := sqlitevfs.MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	prefix := []byte("sqlite/" + db + "/")
	if string(meta[:len(prefix)]) != string(prefix) {
		t.Fatalf("meta key %q is not under %q", meta, prefix)
	}
	end := append([]byte(nil), prefix...)
	end[len(end)-1]++
	kvs, _, _, err := mvcc.Range(t.Context(), prefix, end)
	if err != nil {
		t.Fatalf("Range %q: %v", prefix, err)
	}
	var n int64
	for _, kv := range kvs {
		n += int64(len(kv.Value))
	}
	return n
}

// TestQuotaMVCCService_SQLiteRestoreChargesNetDelta restores a database to a
// revision that differs from it in one rewritten page and two appended
// pages, through the tenant's quota-wrapped MVCC service on every isolation
// type. The restore is admitted under a limit the whole 4-page image would
// exceed (only the rewritten page and the meta record are written), the
// tenant's usage moves by exactly the change in the database's stored bytes,
// and a later write within the limit succeeds.
func TestQuotaMVCCService_SQLiteRestoreChargesNetDelta(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)

			txn := a.reserved(t)
			for _, p := range []struct {
				pgno int64
				fill byte
			}{{2, 0x52}, {5, 0x55}, {6, 0x56}} {
				if n, err := txn.WriteAt(wiringPage(p.fill), (p.pgno-1)*wiringPageSize); err != nil || n != wiringPageSize {
					t.Fatalf("WriteAt page %d = %d, %v", p.pgno, n, err)
				}
			}
			if _, err := txn.Commit(t.Context()); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			a.assertPages(t, 0x41, 0x52, 0x43, 0x44, 0x55, 0x56)

			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, mvccSvc, wiringDB)
			usageBefore := q.acct.Usage(lockTenantA)

			// The rewritten page and the meta record fit; the 4-page image
			// the plan lists does not.
			q.ts.limit.Store(usageBefore + 2*wiringPageSize)
			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			if _, err := mvccSvc.RestoreToRevision(t.Context(), req); err != nil {
				t.Fatalf("restore of a database differing in 3 pages = %v, want admitted", err)
			}
			q.store(t, lockTenantA, lockHolderA).assertPages(t, 0x41, 0x42, 0x43, 0x44)

			storedAfter := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if want := int64(-2 * wiringPageSize); storedAfter-storedBefore != want {
				t.Fatalf("restore changed the stored bytes by %d, want %d (two truncated pages)", storedAfter-storedBefore, want)
			}
			if got, want := q.acct.Usage(lockTenantA)-usageBefore, storedAfter-storedBefore; got != want {
				t.Fatalf("restore moved usage by %d, want the net stored delta %d", got, want)
			}

			// A later write within the limit is admitted.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + 2*wiringPageSize)
			b := q.store(t, lockTenantA, lockHolderA)
			b.commitPages(t, 0x61)
			b.assertPages(t, 0x61, 0x42, 0x43, 0x44)
		})
	}
}

// A database restored to a revision before it was created is removed, and
// the tenant's usage gives back every byte it stored.
func TestQuotaMVCCService_SQLiteRestoreBeforeCreationCreditsTheDatabase(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			// A key outside the database gives the store a revision the
			// database postdates.
			if err := mvccSvc.Put(t.Context(), "other/k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			r := a.revision(t)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)

			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if storedBefore == 0 {
				t.Fatal("the database stores no bytes before the restore")
			}
			usageBefore := q.acct.Usage(lockTenantA)

			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			if _, err := mvccSvc.RestoreToRevision(t.Context(), req); err != nil {
				t.Fatalf("restore to before the database existed = %v", err)
			}
			storedAfter := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if storedAfter != 0 {
				t.Fatalf("the removed database still stores %d bytes", storedAfter)
			}
			if got, want := q.acct.Usage(lockTenantA)-usageBefore, storedAfter-storedBefore; got != want {
				t.Fatalf("removing the database moved usage by %d, want the net stored delta %d", got, want)
			}
		})
	}
}

// A database whose current metadata declares more pages than one restore may
// span is refused before pricing reads its pages: a forged page count does
// not make the quota wrapper walk billions of keys.
func TestQuotaMVCCService_SQLiteRestoreRefusesForgedCurrentPageCount(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			forged, err := (&sqlitevfs.Meta{FormatVersion: sqlitevfs.FormatVersion, PageSize: wiringPageSize, PageCount: 0xffffffff}).MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary: %v", err)
			}
			w := newRestoreStore(t, q.registry, lockTenantA)
			if _, err := w.backend.Commit(t.Context(), nil, map[string][]byte{string(metaKey): forged}, nil); err != nil {
				t.Fatalf("Commit forged meta: %v", err)
			}
			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			usageBefore := q.acct.Usage(lockTenantA)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			_, err = mvccSvc.RestoreToRevision(ctx, req)
			var tooLarge *service.RestoreScopeTooLargeError
			if !errors.As(err, &tooLarge) {
				t.Fatalf("restore of a database with a forged current page count = %v, want *service.RestoreScopeTooLargeError", err)
			}
			if got := q.acct.Usage(lockTenantA); got != usageBefore {
				t.Fatalf("a refused restore moved usage from %d to %d", usageBefore, got)
			}
		})
	}
}
