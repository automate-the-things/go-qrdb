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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// namedGatedStore is gatedStore for a SQLite database called name.
func namedGatedStore(t *testing.T, svcs *DatabaseServices, name string) *wiringStore {
	t.Helper()
	backend, err := sqlitevfs.NewServiceBackend(svcs.MVCC.(sqlitevfs.ServiceKV), svcs.Transaction.(sqlitevfs.ServiceTxn))
	if err != nil {
		t.Fatalf("NewServiceBackend: %v", err)
	}
	s, err := sqlitevfs.NewStore(backend, name)
	if err != nil {
		t.Fatalf("NewStore(%s): %v", name, err)
	}
	return &wiringStore{store: s, backend: backend}
}

// fillSQLiteQuota creates n SQLite databases named prefix-<i> in svcs, each
// of which must be admitted.
func fillSQLiteQuota(t *testing.T, svcs *DatabaseServices, prefix string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := createDatabase(t, namedGatedStore(t, svcs, fmt.Sprintf("%s-%d", prefix, i)), byte(0x20+i)); err != nil {
			t.Fatalf("create %s-%d under the cap: %v", prefix, i, err)
		}
	}
}

// prepareFencedDrop runs the hook as DatabaseService.DropForTenant does:
// PrepareDrop before the fence, beforeFence in the window up to it, then
// the fenced step. It returns the release (nil for none).
func prepareFencedDrop(t *testing.T, hook sqliteDropRelease, tenantID, db string, beforeFence func()) func(context.Context) {
	t.Helper()
	step := hook.PrepareDrop(t.Context(), tenantID, db)
	if beforeFence != nil {
		beforeFence()
	}
	if step == nil {
		return nil
	}
	return step(t.Context())
}

// TestSQLiteDropRelease_DeleteBeforeFenceCountsOnce: a SQLite database
// deleted after PrepareDrop and before the drop's fence gives its slot back
// once, through the gate; the drop counts at the fence and so releases only
// the databases still there. The other qrdb database's slot survives.
func TestSQLiteDropRelease_DeleteBeforeFenceCountsOnce(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "dropped", 2)
			// The tenant's surviving qrdb database holds the third slot.
			fillSQLiteQuota(t, gatedServices(t, build(t).registry, lockTenantA, fakes), "kept", 1)

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, func() {
				metaKey, err := sqlitevfs.MetaKey("dropped-0")
				if err != nil {
					t.Fatalf("MetaKey: %v", err)
				}
				del := []service.Op{{Type: service.OpDelete, Key: metaKey}}
				if resp, err := svcs.Transaction.Execute(t.Context(), nil, del, nil); err != nil || resp == nil || !resp.Succeeded {
					t.Fatalf("delete before the fence: %+v, %v", resp, err)
				}
			})
			if release == nil {
				t.Fatal("fenced step of a database still holding a SQLite database returned no release")
			}
			release(t.Context())
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after the drop = %d, want 1 (the surviving database's slot)", usage)
			}
		})
	}
}

// TestSQLiteDropRelease_DroppedDatabaseGivesBackItsSlots fills the tenant's
// sqlite_databases cap, drops the qrdb database that holds them, and fills
// the cap again: the drop gives back one slot per SQLite database it held.
func TestSQLiteDropRelease_DroppedDatabaseGivesBackItsSlots(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "first", capN)
			err := createDatabase(t, namedGatedStore(t, svcs, "over"), 0x11)
			var exceeded *quota.ExceededError
			if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceSQLiteDatabases {
				t.Fatalf("create past the cap = %v, want quota.ExceededError", err)
			}

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(tenantID, db string) (service.MVCCKVServicer, error) {
				if tenantID != lockTenantA || db != lockTestDB {
					t.Fatalf("resolved %s/%s, want %s/%s", tenantID, db, lockTenantA, lockTestDB)
				}
				return svcs.MVCC, nil
			}}
			release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, nil)
			if release == nil {
				t.Fatal("PrepareDrop of a database holding SQLite databases returned no release")
			}
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage before the drop succeeded = %d, want %d (unchanged)", usage, capN)
			}
			// The drop succeeded: DatabaseService.DropForTenant runs the release.
			release(t.Context())
			if usage, _ := fakes.counts(); usage != 0 {
				t.Fatalf("usage after the drop = %d, want 0", usage)
			}

			// A new qrdb database, here a fresh one standing in for it, fills
			// the cap again without a refusal.
			fresh := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, fresh, "second", capN)
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage after refilling = %d, want %d", usage, capN)
			}
		})
	}
}

// TestSQLiteDropRelease_FailedFencedCountUsesPreFenceCount proves a fenced
// count that fails (here a cancelled context) does not strand the slots: the
// count taken before the fence stands in, and the release gives them back.
func TestSQLiteDropRelease_FailedFencedCountReleasesNothing(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "first", capN)

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			step := hook.PrepareDrop(t.Context(), lockTenantA, lockTestDB)
			if step == nil {
				t.Fatal("PrepareDrop of a database holding SQLite databases returned no step")
			}
			// Only the fenced count fails: the backend reads fine up to the
			// fence, so a count taken before it would succeed.
			gate := sqliteGateOf(svcs.MVCC)
			if gate == nil {
				t.Fatal("gated MVCC has no SQLite gate")
			}
			real := gate.backend
			gate.backend = failingCountBackend{Backend: real}
			t.Cleanup(func() { gate.backend = real })

			if release := step(t.Context()); release != nil {
				release(t.Context())
				t.Fatal("a failed fenced count returned a release: a slot a racing delete already gave back is released twice")
			}
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage after the drop = %d, want %d (a failed count releases nothing)", usage, capN)
			}
		})
	}
}

// failingCountBackend fails every revision read, so CountDatabases fails.
type failingCountBackend struct {
	sqlitevfs.Backend
}

var errFencedCount = errors.New("fenced count read failed")

func (failingCountBackend) Revision(context.Context) (int64, error) {
	return 0, errFencedCount
}

// TestSQLiteDropRelease_NoReleaseWithoutSQLite: a database that holds no
// SQLite database, cannot be resolved, or belongs to the system tenant
// releases nothing.
func TestSQLiteDropRelease_NoReleaseWithoutSQLite(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 1, usage: 1}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			if release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop of a database without SQLite databases returned a release")
			}
			if release := prepareFencedDrop(t, hook, tenantid.System, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop for the system tenant returned a release")
			}
			unresolved := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return nil, errors.New("not served")
			}}
			if release := prepareFencedDrop(t, unresolved, lockTenantA, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop of an unresolved database returned a release")
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage = %d, want 1 (unchanged)", usage)
			}
		})
	}
}
