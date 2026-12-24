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

package service

import (
	"context"
	"errors"
	"sync"
	"testing"
)

// slotKeyspace stands in for the SQLite databases each tenant database
// holds in its keyspace, and for the tenant's persisted sqlite_databases
// usage: the drop hook counts the keyspace inside the fence and gives the
// count back from the usage, as the server's hook does, and the keyspace
// reclaimer deletes the keyspace.
type slotKeyspace struct {
	mu       sync.Mutex
	held     map[string]int64
	usage    int64
	released int

	// reclaimFails fails that many keyspace reclamations before deleting.
	reclaimFails int
}

func (k *slotKeyspace) PrepareDrop(_ context.Context, _, name string) DropFencedStep {
	return func(context.Context) func(context.Context) {
		k.mu.Lock()
		n := k.held[name]
		k.mu.Unlock()
		if n == 0 {
			return nil
		}
		return func(context.Context) {
			k.mu.Lock()
			defer k.mu.Unlock()
			k.usage -= n
			k.released++
		}
	}
}

func (k *slotKeyspace) FenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

var errReclaimKeyspace = errors.New("reclaim keyspace failed")

func (k *slotKeyspace) ReclaimDatabaseKeyspace(_ context.Context, _, name, _, _ string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.reclaimFails > 0 {
		k.reclaimFails--
		return errReclaimKeyspace
	}
	delete(k.held, name)
	return nil
}

func (*slotKeyspace) UnfenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

// deleteSQLite deletes one SQLite database of name while it is open, giving
// its slot back as the server's admission gate does.
func (k *slotKeyspace) deleteSQLite(name string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.held[name]--
	k.usage--
}

func (k *slotKeyspace) state(name string) (held, usage int64, released int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.held[name], k.usage, k.released
}

// flakyLogReclaimer fails the first fails log reclamations of a drop, after
// the keyspace was reclaimed, and then reclaims.
type flakyLogReclaimer struct {
	mu    sync.Mutex
	fails int
}

func (r *flakyLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fails > 0 {
		r.fails--
		return errReclaimLogs
	}
	return nil
}

func (*flakyLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	return nil
}

func (*flakyLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error {
	return nil
}

// newSlotDropService returns a service holding tenant "tenant-slots"'s
// database name with 3 SQLite databases of a usage of 5.
func newSlotDropService(t *testing.T, name string) (*DatabaseService, *slotKeyspace, context.Context) {
	t.Helper()
	svc := newTestDatabaseService(t).(*DatabaseService)
	ks := &slotKeyspace{held: map[string]int64{name: 3}, usage: 5}
	svc.SetDropHook(ks)
	ctx := tenantCtx("tenant-slots")
	if _, err := svc.CreateForTenant(ctx, testDBConfig(name)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	svc.manager.SetKeyspaceReclaimer(ks)
	return svc, ks, ctx
}

// A drop that fails after its keyspace was reclaimed, and is retried, gives
// the tenant's SQLite slots back exactly once: the retry counts nothing left
// in the reclaimed keyspace, and releases what the failed attempt counted.
func TestDropForTenant_RetryAfterReclaimReleasesSlotsOnce(t *testing.T) {
	svc, ks, ctx := newSlotDropService(t, "retried")
	svc.SetLogReclaimer(&flakyLogReclaimer{fails: 1})

	if err := svc.DropForTenant(ctx, "retried"); !errors.Is(err, errReclaimLogs) {
		t.Fatalf("first DropForTenant = %v, want the log reclamation failure", err)
	}
	if held, usage, released := ks.state("retried"); held != 0 || usage != 5 || released != 0 {
		t.Fatalf("after the failed drop: held=%d usage=%d released=%d, want 0/5/0 (keyspace reclaimed, nothing released)", held, usage, released)
	}

	if err := svc.DropForTenant(ctx, "retried"); err != nil {
		t.Fatalf("retried DropForTenant: %v", err)
	}
	if _, usage, released := ks.state("retried"); usage != 2 || released != 1 {
		t.Fatalf("after the retried drop: usage=%d released=%d, want 2/1", usage, released)
	}

	if err := svc.DropForTenant(ctx, "retried"); err == nil {
		t.Fatal("DropForTenant of a dropped database = nil, want an error")
	}
	if _, usage, released := ks.state("retried"); usage != 2 || released != 1 {
		t.Fatalf("after a drop of the dropped database: usage=%d released=%d, want 2/1 (no second release)", usage, released)
	}

	// A database created again under the name starts with no held release.
	if _, err := svc.CreateForTenant(ctx, testDBConfig("retried")); err != nil {
		t.Fatalf("CreateForTenant again: %v", err)
	}
	if err := svc.DropForTenant(ctx, "retried"); err != nil {
		t.Fatalf("DropForTenant of the new database: %v", err)
	}
	if _, usage, released := ks.state("retried"); usage != 2 || released != 1 {
		t.Fatalf("after dropping the new, empty database: usage=%d released=%d, want 2/1", usage, released)
	}
}

// A drop rolled back completely leaves the database open, so the count its
// fenced step took is forgotten: a SQLite database deleted in between gives
// its own slot back, and the next drop releases only what it counts.
func TestDropForTenant_RolledBackDropReleasesFreshCount(t *testing.T) {
	svc, ks, ctx := newSlotDropService(t, "rolled")
	ks.reclaimFails = 1

	err := svc.DropForTenant(ctx, "rolled")
	if !errors.Is(err, errReclaimKeyspace) || !dropRolledBack(err) {
		t.Fatalf("first DropForTenant = %v, want a rolled-back keyspace reclamation failure", err)
	}
	ks.deleteSQLite("rolled")
	if held, usage, _ := ks.state("rolled"); held != 2 || usage != 4 {
		t.Fatalf("after deleting one SQLite database: held=%d usage=%d, want 2/4", held, usage)
	}

	if err := svc.DropForTenant(ctx, "rolled"); err != nil {
		t.Fatalf("retried DropForTenant: %v", err)
	}
	if _, usage, released := ks.state("rolled"); usage != 2 || released != 1 {
		t.Fatalf("after the retried drop: usage=%d released=%d, want 2/1", usage, released)
	}
}
