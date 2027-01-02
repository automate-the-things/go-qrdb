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

package service

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// recordingDropHook counts the drops it prepared, the fenced steps and the
// releases it ran; events, when set, logs the fenced step in order.
type recordingDropHook struct {
	prepared []string
	fenced   int
	released int
	events   *[]string
}

func (h *recordingDropHook) PrepareDrop(_ context.Context, tenantID, name string) DropFencedStep {
	h.prepared = append(h.prepared, tenantID+"/"+name)
	return func(context.Context) func(context.Context) {
		h.fenced++
		if h.events != nil {
			*h.events = append(*h.events, "count")
		}
		return func(context.Context) { h.released++ }
	}
}

// orderReclaimer logs the fence and the reclamation of a drop.
type orderReclaimer struct{ events *[]string }

func (r orderReclaimer) FenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	*r.events = append(*r.events, "fence")
	return nil
}

func (r orderReclaimer) ReclaimDatabaseKeyspace(context.Context, string, string, string, string) error {
	*r.events = append(*r.events, "reclaim")
	return nil
}

func (orderReclaimer) UnfenceDatabaseKeyspace(context.Context, string, string, string, string) error {
	return nil
}

// TestDropForTenant_DropHookCountsInsideTheFence: the hook's fenced step
// runs after the keyspace fence -- no write, such as a concurrent delete of
// a counted SQLite meta record, lands after it -- and before the data is
// reclaimed, so the count it settles is the database's final state.
func TestDropForTenant_DropHookCountsInsideTheFence(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	var events []string
	hook := &recordingDropHook{events: &events}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("fenced")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	svc.manager.SetKeyspaceReclaimer(orderReclaimer{events: &events})
	if err := svc.DropForTenant(ctx, "fenced"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if want := []string{"fence", "count", "reclaim"}; !slices.Equal(events, want) {
		t.Fatalf("drop order = %v, want %v", events, want)
	}
	if hook.released != 1 {
		t.Fatalf("released = %d, want 1", hook.released)
	}
}

// failingLogReclaimer passes the drop's precheck and then fails to reclaim
// the logs, so the manager's drop is refused after it began.
type failingLogReclaimer struct{}

var errReclaimLogs = errors.New("reclaim logs failed")

func (failingLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error {
	return errReclaimLogs
}

func (failingLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	return nil
}

func (failingLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error {
	return nil
}

func TestDropForTenant_DropHookReleasesOnlyOnSuccess(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	hook := &recordingDropHook{}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("hooked")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if err := svc.DropForTenant(ctx, "hooked"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if len(hook.prepared) != 1 || hook.prepared[0] != "tenant-hook/hooked" {
		t.Fatalf("prepared = %v, want [tenant-hook/hooked]", hook.prepared)
	}
	if hook.released != 1 {
		t.Fatalf("released after a successful drop = %d, want 1", hook.released)
	}
}

func TestDropForTenant_DropHookKeepsSlotsOnRefusedDrop(t *testing.T) {
	svc := newTestDatabaseService(t).(*DatabaseService)
	hook := &recordingDropHook{}
	svc.SetDropHook(hook)
	ctx := tenantCtx("tenant-hook")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("refused")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	svc.SetLogReclaimer(failingLogReclaimer{})
	if err := svc.DropForTenant(ctx, "refused"); err == nil {
		t.Fatal("DropForTenant with a failing log reclaim = nil, want an error")
	}
	if len(hook.prepared) != 1 {
		t.Fatalf("prepared = %v, want one prepare before the refusal", hook.prepared)
	}
	if hook.released != 0 {
		t.Fatalf("released after a refused drop = %d, want 0", hook.released)
	}
}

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

// TestBoundedCreate_ExpiredDeadline pins which error a create returns once
// the service's deadline has passed: the missing-custody refusal as it is,
// every other error as the retryable timeout.
func TestBoundedCreate_ExpiredDeadline(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)
	WithDatabaseCreateTimeout(time.Millisecond)(svc)
	run := func(stepErr error) error {
		_, err := svc.boundedCreate(context.Background(), "vault", func(ctx context.Context) (*database.DatabaseInfo, error) {
			<-ctx.Done()
			return nil, stepErr
		})
		return err
	}

	custody := &database.ShamirCustodyNotConfiguredError{Name: "vault"}
	if err := run(custody); err != error(custody) {
		t.Errorf("custody refusal past the deadline = %v (%T), want it unchanged", err, err)
	}
	for _, stepErr := range []error{context.DeadlineExceeded, errors.New("step cut short")} {
		var timeoutErr *DatabaseCreateTimeoutError
		if err := run(stepErr); !errors.As(err, &timeoutErr) || !errors.Is(err, stepErr) {
			t.Errorf("%v past the deadline = %v (%T), want *DatabaseCreateTimeoutError wrapping it", stepErr, err, err)
		}
	}
}

// TestCreate_ShamirWithoutCustody_ExpiredDeadline drives both create paths,
// the system tenant's and a tenant's, past their deadline on a node with no
// share-holder custody: the caller gets the permanent refusal, not a timeout
// to retry, and no database is left.
func TestCreate_ShamirWithoutCustody_ExpiredDeadline(t *testing.T) {
	for name, create := range map[string]func(*DatabaseService, database.DatabaseConfig) error{
		"system": func(s *DatabaseService, cfg database.DatabaseConfig) error {
			_, err := s.CreateWithCredentials(context.Background(), cfg, seal.Credentials{})
			return err
		},
		"tenant": func(s *DatabaseService, cfg database.DatabaseConfig) error {
			_, err := s.CreateForTenantWithCredentials(tenantCtx("acme"), cfg, seal.Credentials{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			svc, mgr := newTestDatabaseServiceWithBarrier(t)
			WithDatabaseCreateTimeout(time.Nanosecond)(svc)
			err := create(svc, database.DatabaseConfig{
				Name: "vault", Backend: database.BackendPebble, DataDir: t.TempDir(),
				Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModeShamir, SharesRequired: 2, SharesTotal: 3},
			})
			var custodyErr *database.ShamirCustodyNotConfiguredError
			if !errors.As(err, &custodyErr) {
				t.Fatalf("create = %v (%T), want *database.ShamirCustodyNotConfiguredError", err, err)
			}
			var timeoutErr *DatabaseCreateTimeoutError
			if errors.As(err, &timeoutErr) {
				t.Fatalf("create = %v, want the refusal, not the retryable timeout", err)
			}
			if _, getErr := mgr.Get("vault"); getErr == nil {
				t.Error("the refused create left the database behind")
			}
		})
	}
}
