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

package seal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// assignmentAbsent reports whether reg's catalog holds no assignment for
// tenantID, failing on any other lookup error.
func assignmentAbsent(t *testing.T, reg *BarrierRegistry, tenantID string) bool {
	t.Helper()
	allocator, _ := reg.volumeResources()
	_, err := allocator.Resolve(context.Background(), tenantID)
	if err == nil {
		return false
	}
	var notFound *volume.AssignmentNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("Resolve(%s): %v", tenantID, err)
	}
	return true
}

func TestRegisterFreshBarrierTenant_Preconditions(t *testing.T) {
	ctx := context.Background()

	reg, _, _ := newPooledRegistryUnsealed(t)
	if _, err := reg.RegisterFreshBarrierTenant(ctx, "", false); !errors.Is(err, ErrEmptyTenantID) {
		t.Fatalf("empty tenant ID = %v, want ErrEmptyTenantID", err)
	}

	bare, err := NewBarrierRegistry(poolTestLogger(), newPoolSystemBarrier(t))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if _, err := bare.RegisterFreshBarrierTenant(ctx, "t1", false); !errors.Is(err, ErrPoolNotConfigured) {
		t.Fatalf("no volume pool = %v, want ErrPoolNotConfigured", err)
	}

	catalog, open, _ := newTestVolumeFixture(t)
	noStores, err := NewBarrierRegistry(poolTestLogger(), newPoolSystemBarrier(t),
		WithVolumeAllocator(catalog), WithVolumeResolver(open))
	if err != nil {
		t.Fatalf("NewBarrierRegistry: %v", err)
	}
	if _, err := noStores.RegisterFreshBarrierTenant(ctx, "t1", false); !errors.Is(err, ErrPerTenantRegistryNotConfigured) {
		t.Fatalf("no per-tenant registry = %v, want ErrPerTenantRegistryNotConfigured", err)
	}
	if !assignmentAbsent(t, noStores, "t1") {
		t.Fatal("a registration refused for its missing per-tenant registry reserved an assignment")
	}

	sealed, _, _ := newPooledRegistry(t)
	if _, err := sealed.RegisterFreshBarrierTenant(ctx, "t1", false); !errors.Is(err, ErrSealed) {
		t.Fatalf("sealed system barrier = %v, want ErrSealed", err)
	}
	if !assignmentAbsent(t, sealed, "t1") {
		t.Fatal("a refused registration reserved an assignment")
	}
}

// A tenant the restore recreates on an empty location is reserved and
// registered there, under the pool root.
func TestRegisterFreshBarrierTenant_EmptyLocationRegisters(t *testing.T) {
	ctx := context.Background()
	reg, roots, _ := newPooledRegistryUnsealed(t)

	tb, err := reg.RegisterFreshBarrierTenant(ctx, "fresh", false)
	if err != nil {
		t.Fatalf("RegisterFreshBarrierTenant: %v", err)
	}
	if tb == nil {
		t.Fatal("nil TenantBarrier")
	}
	if assignmentAbsent(t, reg, "fresh") {
		t.Fatal("no assignment reserved for the recreated tenant")
	}
	got, err := reg.GetTenant("fresh")
	if err != nil || got != tb {
		t.Fatalf("GetTenant = %p, %v; want the registered barrier %p", got, err, tb)
	}
	assertPebbleAtPath(t, filepath.Join(roots[0], "fresh", "barrier"))
}

// A tenant whose pool location already holds data (a volume that outlived
// the node's data directory) is refused before anything opens it; the
// assignment this call reserved is taken back, and one the caller reserved
// before is kept.
func TestRegisterFreshBarrierTenant_OccupiedLocationRefused(t *testing.T) {
	ctx := context.Background()

	for _, preReserved := range []bool{false, true} {
		reg, roots, _ := newPooledRegistryUnsealed(t)
		const tenantID = "occupied"
		dir := filepath.Join(roots[0], tenantID)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		leftover := filepath.Join(dir, "leftover")
		if err := os.WriteFile(leftover, []byte("old tenant data"), 0o600); err != nil {
			t.Fatal(err)
		}
		if preReserved {
			reserveVolumeTenant(t, reg, tenantID)
		}

		_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
		var occ *TenantLocationOccupiedError
		if !errors.As(err, &occ) || occ.TenantID != tenantID || occ.Path != dir {
			t.Fatalf("preReserved=%v: err = %v, want TenantLocationOccupiedError for %s at %s", preReserved, err, tenantID, dir)
		}
		if msg := occ.Error(); !strings.Contains(msg, tenantID) || strings.Contains(msg, roots[0]) {
			t.Fatalf("error text %q must name the tenant and not the node-local path", msg)
		}
		if absent := assignmentAbsent(t, reg, tenantID); absent == preReserved {
			t.Fatalf("preReserved=%v: assignment absent=%v after the refusal", preReserved, absent)
		}
		if _, err := reg.GetTenant(tenantID); err == nil {
			t.Fatalf("preReserved=%v: a refused tenant was registered", preReserved)
		}
		if b, err := os.ReadFile(leftover); err != nil || string(b) != "old tenant data" {
			t.Fatalf("preReserved=%v: the occupied location's data changed: %q, %v", preReserved, b, err)
		}
	}
}

// A location that cannot be listed is refused with the read error, and the
// assignment this call reserved is taken back.
func TestRegisterFreshBarrierTenant_UnreadableLocationRefused(t *testing.T) {
	ctx := context.Background()
	reg, roots, _ := newPooledRegistryUnsealed(t)
	const tenantID = "notadir"
	if err := os.WriteFile(filepath.Join(roots[0], tenantID), []byte("a file, not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
	if err == nil {
		t.Fatal("a location that is a file was accepted")
	}
	var occ *TenantLocationOccupiedError
	if errors.As(err, &occ) {
		t.Fatalf("err = %v; a location that cannot be listed is not an occupied one", err)
	}
	if !errors.Is(err, syscall.ENOTDIR) || strings.Contains(err.Error(), roots[0]) {
		t.Fatalf("err = %v, want the listing's failure, without the node-local path", err)
	}
	if !assignmentAbsent(t, reg, tenantID) {
		t.Fatal("the assignment this call reserved was kept after the refusal")
	}
}

// A registration that fails after the location check (here the migration
// recovery that runs once the tenant's store is open) takes back what it
// made: the store it opened, everything it wrote at the location, and the
// assignment it reserved; a retry then registers on the empty location.
func TestRegisterFreshBarrierTenant_FailedRegistrationRollsBack(t *testing.T) {
	ctx := context.Background()
	reg, roots, _ := newPooledRegistryUnsealed(t)
	const tenantID = "rollback"
	cause := errors.New("migration recovery refused")
	fail := true
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error {
		if fail {
			return cause
		}
		return nil
	}))

	_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
	if !errors.Is(err, cause) {
		t.Fatalf("err = %v, want the registration's failure %v", err, cause)
	}
	if !assignmentAbsent(t, reg, tenantID) {
		t.Fatal("the assignment the failed registration reserved was kept")
	}
	if _, err := reg.GetTenant(tenantID); err == nil {
		t.Fatal("a failed registration left a barrier registered")
	}
	if _, err := reg.perTenantRegistry().Get(tenantID); err == nil {
		t.Fatal("a failed registration left its store open")
	}
	if _, err := os.Stat(filepath.Join(roots[0], tenantID)); !os.IsNotExist(err) {
		t.Fatalf("the failed registration's location: %v; want it removed", err)
	}

	fail = false
	if _, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false); err != nil {
		t.Fatalf("retry after the failed registration: %v", err)
	}
	assertPebbleAtPath(t, filepath.Join(roots[0], tenantID, "barrier"))
}

// hookedAllocator is a volume.Allocator whose calls a test intercepts.
type hookedAllocator struct {
	volume.Allocator
	onResolve  func()
	resolveErr error
	reserveErr error
	releaseErr error
}

func (a *hookedAllocator) Resolve(ctx context.Context, tenantID string) (*volume.Assignment, error) {
	if a.onResolve != nil {
		a.onResolve()
	}
	if a.resolveErr != nil {
		return nil, a.resolveErr
	}
	return a.Allocator.Resolve(ctx, tenantID)
}

func (a *hookedAllocator) Reserve(ctx context.Context, tenantID, pool, path string, reserveBytes int64) (*volume.Assignment, error) {
	if a.reserveErr != nil {
		return nil, a.reserveErr
	}
	return a.Allocator.Reserve(ctx, tenantID, pool, path, reserveBytes)
}

func (a *hookedAllocator) Release(ctx context.Context, tenantID string) error {
	if a.releaseErr != nil {
		return a.releaseErr
	}
	return a.Allocator.Release(ctx, tenantID)
}

// hookAllocator puts a hookedAllocator in front of reg's catalog.
func hookAllocator(reg *BarrierRegistry) *hookedAllocator {
	allocator, _ := reg.volumeResources()
	h := &hookedAllocator{Allocator: allocator}
	reg.Attach(WithVolumeAllocator(h))
	return h
}

// failRegistration makes every registration on reg fail with cause once the
// tenant's store is open.
func failRegistration(reg *BarrierRegistry, cause error) {
	reg.Attach(WithMigrationRecoverer(func(context.Context, StorageBackend, string) error { return cause }))
}

// No other registration of the tenant gets between the location check and
// the registration: one that did would have its store closed and its data
// deleted by the take-back of the call it overtook.
func TestRegisterFreshBarrierTenant_ExcludesOtherRegistrations(t *testing.T) {
	ctx := context.Background()
	reg, _, _ := newPooledRegistryUnsealed(t)
	const tenantID = "contended"
	h := hookAllocator(reg)
	tries, intruding := 0, false
	h.onResolve = func() {
		if intruding {
			return // the intruder's own lookup
		}
		intruding = true
		defer func() { intruding = false }()
		tries++
		if _, _, err := reg.RegisterVolumeTenant(ctx, tenantID, false); !errors.Is(err, ErrTenantAlreadyExists) {
			t.Errorf("registration %d during the fresh one = %v, want ErrTenantAlreadyExists", tries, err)
		}
	}
	tb, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
	if err != nil {
		t.Fatalf("RegisterFreshBarrierTenant: %v", err)
	}
	if tries < 2 {
		t.Fatalf("the hook ran %d times, want it at the reservation and at the location check", tries)
	}
	if got, err := reg.GetTenant(tenantID); err != nil || got != tb {
		t.Fatalf("GetTenant = %p, %v; want %p", got, err, tb)
	}
}

// A tenant already registered, or whose store another registration left
// open, is refused and its store and assignment are left alone.
func TestRegisterFreshBarrierTenant_ExistingTenantUntouched(t *testing.T) {
	ctx := context.Background()
	reg, roots, stores := newPooledRegistryUnsealed(t)
	tb, err := reg.RegisterBarrierTenant(ctx, "live", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterFreshBarrierTenant(ctx, "live", false); !errors.Is(err, ErrTenantAlreadyExists) {
		t.Fatalf("registered tenant = %v, want ErrTenantAlreadyExists", err)
	}
	if got, err := reg.GetTenant("live"); err != nil || got != tb {
		t.Fatalf("GetTenant = %p, %v; want %p", got, err, tb)
	}
	if assignmentAbsent(t, reg, "live") {
		t.Fatal("the registered tenant's assignment was released")
	}

	elsewhere := filepath.Join(t.TempDir(), "store")
	opened, err := stores.Open(ctx, "open", elsewhere)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterFreshBarrierTenant(ctx, "open", false); !errors.Is(err, ErrTenantAlreadyExists) {
		t.Fatalf("open store = %v, want ErrTenantAlreadyExists", err)
	}
	if got, err := stores.Get("open"); err != nil || got != opened {
		t.Fatalf("the open store was closed: %v", err)
	}
	if !assignmentAbsent(t, reg, "open") {
		t.Fatal("a refused registration reserved an assignment")
	}
	assertNoPebbleAtPath(t, filepath.Join(roots[0], "open", "barrier"))
}

// A tenant a move step holds closed is refused before its directory, which
// the move is copying, is looked at or removed.
func TestRegisterFreshBarrierTenant_MoveHeldRefused(t *testing.T) {
	reg, roots, _ := newPooledRegistryUnsealed(t)
	const tenantID = "moving"
	reserveVolumeTenant(t, reg, tenantID)
	dir := filepath.Join(roots[0], tenantID)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	reg.moveHeld.Store(tenantID, struct{}{})
	_, err := reg.RegisterFreshBarrierTenant(context.Background(), tenantID, false)
	var held *TenantMoveHeldError
	if !errors.As(err, &held) || held.TenantID != tenantID {
		t.Fatalf("err = %v, want TenantMoveHeldError", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("the move's directory: %v", err)
	}
	if assignmentAbsent(t, reg, tenantID) {
		t.Fatal("the moving tenant's assignment was released")
	}
}

// A failed registration on an assignment the caller reserved before empties
// the location and keeps that assignment.
func TestRegisterFreshBarrierTenant_FailureKeepsEarlierAssignment(t *testing.T) {
	reg, roots, _ := newPooledRegistryUnsealed(t)
	const tenantID = "earlier"
	reserveVolumeTenant(t, reg, tenantID)
	cause := errors.New("migration recovery refused")
	failRegistration(reg, cause)
	if _, err := reg.RegisterFreshBarrierTenant(context.Background(), tenantID, false); !errors.Is(err, cause) {
		t.Fatalf("err = %v, want %v", err, cause)
	}
	if assignmentAbsent(t, reg, tenantID) {
		t.Fatal("an assignment this call did not reserve was released")
	}
	if _, err := os.Stat(filepath.Join(roots[0], tenantID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the failed registration's location: %v; want it removed", err)
	}
}

// A registration that fails because its caller stopped waiting is taken back
// in full all the same.
func TestRegisterFreshBarrierTenant_CancelledRegistrationRollsBack(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg, roots, stores := newPooledRegistryUnsealed(t)
	const tenantID = "cancelled"
	reg.Attach(WithMigrationRecoverer(func(rctx context.Context, _ StorageBackend, _ string) error {
		cancel()
		return rctx.Err()
	}))
	if _, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if _, err := stores.Get(tenantID); err == nil {
		t.Fatal("the store was left open")
	}
	if _, err := os.Stat(filepath.Join(roots[0], tenantID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the location: %v; want it removed", err)
	}
	if !assignmentAbsent(t, reg, tenantID) {
		t.Fatal("the assignment was kept")
	}
}

// closeFailRegistry is a per-tenant registry whose Close fails with err.
type closeFailRegistry struct {
	pebblestore.PerTenantRegistry
	err error
}

func (s closeFailRegistry) Close(context.Context, string) error { return s.err }

// A take-back that cannot finish reports its own failure beside the
// registration's, and keeps the assignment while the location still holds
// something, so the location can be found and removed later.
func TestRegisterFreshBarrierTenant_TakeBackFailures(t *testing.T) {
	ctx := context.Background()
	cause := errors.New("migration recovery refused")
	undo := errors.New("take-back failed")
	const tenantID = "stuck"

	t.Run("store close", func(t *testing.T) {
		reg, roots, stores := newPooledRegistryUnsealed(t)
		reg.Attach(WithPerTenantRegistry(closeFailRegistry{PerTenantRegistry: stores, err: undo}))
		failRegistration(reg, cause)
		_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
		var closeErr *TenantStoreCloseError
		if !errors.Is(err, cause) || !errors.Is(err, undo) || !errors.As(err, &closeErr) {
			t.Fatalf("err = %v, want the cause and TenantStoreCloseError", err)
		}
		assertPebbleAtPath(t, filepath.Join(roots[0], tenantID, "barrier"))
		if assignmentAbsent(t, reg, tenantID) {
			t.Fatal("the assignment of a location still in use was released")
		}
	})

	t.Run("directory removal", func(t *testing.T) {
		reg, _, stores := newPooledRegistryUnsealed(t)
		reg.Attach(WithDirectoryRemover(failingRemover{err: undo}))
		failRegistration(reg, cause)
		_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
		var removeErr *TenantDataRootRemoveError
		if !errors.Is(err, cause) || !errors.Is(err, undo) || !errors.As(err, &removeErr) {
			t.Fatalf("err = %v, want the cause and TenantDataRootRemoveError", err)
		}
		if _, err := stores.Get(tenantID); err == nil {
			t.Fatal("the store was left open")
		}
		if assignmentAbsent(t, reg, tenantID) {
			t.Fatal("the assignment of a location that still holds data was released")
		}
	})

	t.Run("assignment release", func(t *testing.T) {
		reg, _, _ := newPooledRegistryUnsealed(t)
		hookAllocator(reg).releaseErr = undo
		failRegistration(reg, cause)
		_, err := reg.RegisterFreshBarrierTenant(ctx, tenantID, false)
		var recordErr *TenantRecordDeleteError
		if !errors.Is(err, cause) || !errors.Is(err, undo) || !errors.As(err, &recordErr) {
			t.Fatalf("err = %v, want the cause and TenantRecordDeleteError", err)
		}
	})
}

// A catalog that cannot be read or written refuses the registration before
// anything is opened.
func TestRegisterFreshBarrierTenant_CatalogFailuresRefused(t *testing.T) {
	ctx := context.Background()
	cause := errors.New("catalog unavailable")
	for name, arm := range map[string]func(*hookedAllocator){
		"resolve": func(h *hookedAllocator) { h.resolveErr = cause },
		"reserve": func(h *hookedAllocator) { h.reserveErr = cause },
		"resolve after reserve": func(h *hookedAllocator) {
			calls := 0
			h.onResolve = func() {
				if calls++; calls == 2 {
					h.resolveErr = cause
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			reg, roots, _ := newPooledRegistryUnsealed(t)
			h := hookAllocator(reg)
			arm(h)
			if _, err := reg.RegisterFreshBarrierTenant(ctx, "t1", false); !errors.Is(err, cause) {
				t.Fatalf("err = %v, want %v", err, cause)
			}
			h.onResolve, h.resolveErr = nil, nil
			if !assignmentAbsent(t, reg, "t1") {
				t.Fatal("a refused registration kept an assignment")
			}
			if _, err := os.Stat(filepath.Join(roots[0], "t1")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the location: %v; want nothing made", err)
			}
		})
	}
}

func TestCarriedKeyringInstallError_NamesTenantAndWrapsCause(t *testing.T) {
	cause := errors.New("record refused")
	err := error(&CarriedKeyringInstallError{TenantID: "t9", Err: cause})
	if !errors.Is(err, cause) {
		t.Fatal("CarriedKeyringInstallError does not unwrap to its cause")
	}
	if msg := err.Error(); !strings.Contains(msg, "t9") || !strings.Contains(msg, cause.Error()) {
		t.Fatalf("error text %q does not name the tenant and the cause", msg)
	}
}

// A carried keyring for a tenant this node never registered, or a carried
// value that is not a keyring, is an install error and stays carried; a
// tenant with nothing carried installs nothing.
func TestInstallCarriedKeyring_Refusals(t *testing.T) {
	ctx := context.Background()
	reg, _, _ := newPooledRegistryUnsealed(t)

	if installed, err := reg.installCarriedKeyring(ctx, "none", failedUnseal{}); installed || err != nil {
		t.Fatalf("nothing carried: installed=%v err=%v", installed, err)
	}

	handed := []byte("keyring")
	reg.SetCarriedRecoveryKeyrings(map[string][]byte{"unregistered": handed, "empty": nil})
	if reg.hasCarriedKeyring("empty") {
		t.Fatal("an empty keyring was carried")
	}
	clear(handed)
	if v, _ := reg.carriedKeyrings.Load("unregistered"); !reflect.DeepEqual(v, []byte("keyring")) {
		t.Fatalf("carried keyring = %q; it shares the caller's memory", v)
	}
	installed, err := reg.installCarriedKeyring(ctx, "unregistered", failedUnseal{})
	var ie *CarriedKeyringInstallError
	if installed || !errors.As(err, &ie) || ie.TenantID != "unregistered" || !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("unregistered tenant: installed=%v err=%v", installed, err)
	}
	if !reg.hasCarriedKeyring("unregistered") {
		t.Fatal("a failed install consumed the keyring")
	}

	reg.carriedKeyrings.Store("odd", "not bytes")
	installed, err = reg.installCarriedKeyring(ctx, "odd", failedUnseal{})
	if installed || !errors.As(err, &ie) || ie.TenantID != "odd" || !errors.Is(err, errCarriedKeyringType) {
		t.Fatalf("non-keyring value: installed=%v err=%v", installed, err)
	}
	if !reg.hasCarriedKeyring("odd") {
		t.Fatal("a refused value was dropped")
	}
}

// ScanStored hands back each record as the backend stores it, ciphertext
// that Decrypt opens under the tenant's key, and refuses a sealed barrier.
func TestTenantBarrier_ScanStoredAndDecrypt(t *testing.T) {
	ctx := context.Background()
	reg, _, _ := newPooledRegistryUnsealed(t)
	const tenantID = "scan"
	reserveVolumeTenant(t, reg, tenantID)
	if _, _, err := reg.RegisterVolumeTenant(ctx, tenantID, false); err != nil {
		t.Fatalf("RegisterVolumeTenant: %v", err)
	}
	if err := reg.InitializeTenant(ctx, tenantID, Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"rows/a": "alpha", "rows/b": "beta"}
	for k, v := range want {
		if err := tb.Barrier().Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	if err := tb.Barrier().Put(ctx, "other/c", []byte("gamma")); err != nil {
		t.Fatal(err)
	}

	got := map[string]string{}
	var ciphertext []byte
	err = tb.ScanStored(ctx, "rows/", func(key string, stored []byte) error {
		if strings.Contains(string(stored), want[key]) {
			t.Errorf("record %s is stored in the clear", key)
		}
		ciphertext = append([]byte(nil), stored...)
		pt, derr := tb.Decrypt(ciphertext)
		if derr != nil {
			return derr
		}
		got[key] = string(pt)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanStored: %v", err)
	}
	if len(got) != len(want) || got["rows/a"] != "alpha" || got["rows/b"] != "beta" {
		t.Fatalf("scanned %v, want %v", got, want)
	}

	stop := errors.New("stop")
	if err := tb.ScanStored(ctx, "rows/", func(string, []byte) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("callback error = %v, want it returned", err)
	}

	if err := tb.Barrier().Seal(); err != nil {
		t.Fatal(err)
	}
	if err := tb.ScanStored(ctx, "rows/", func(string, []byte) error { return nil }); !errors.Is(err, ErrSealed) {
		t.Fatalf("ScanStored on a sealed barrier = %v, want ErrSealed", err)
	}
	if _, err := tb.Decrypt(ciphertext); !errors.Is(err, ErrSealed) {
		t.Fatalf("Decrypt on a sealed barrier = %v, want ErrSealed", err)
	}
}
