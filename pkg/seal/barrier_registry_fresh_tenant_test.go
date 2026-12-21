package seal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	if _, err := bare.RegisterFreshBarrierTenant(ctx, "t1", false); !errors.Is(err, ErrPerTenantRegistryNotConfigured) {
		t.Fatalf("no per-tenant registry = %v, want ErrPerTenantRegistryNotConfigured", err)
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
		if msg := occ.Error(); !strings.Contains(msg, tenantID) || !strings.Contains(msg, dir) {
			t.Fatalf("error text %q does not name the tenant and its location", msg)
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

	if installed, err := reg.installCarriedKeyring(ctx, "none"); installed || err != nil {
		t.Fatalf("nothing carried: installed=%v err=%v", installed, err)
	}

	reg.SetCarriedRecoveryKeyrings(map[string][]byte{"unregistered": []byte("keyring"), "empty": nil})
	if reg.hasCarriedKeyring("empty") {
		t.Fatal("an empty keyring was carried")
	}
	installed, err := reg.installCarriedKeyring(ctx, "unregistered")
	var ie *CarriedKeyringInstallError
	if installed || !errors.As(err, &ie) || ie.TenantID != "unregistered" {
		t.Fatalf("unregistered tenant: installed=%v err=%v", installed, err)
	}
	if !reg.hasCarriedKeyring("unregistered") {
		t.Fatal("a failed install consumed the keyring")
	}

	reg.carriedKeyrings.Store("odd", "not bytes")
	installed, err = reg.installCarriedKeyring(ctx, "odd")
	if installed || !errors.As(err, &ie) || ie.TenantID != "odd" {
		t.Fatalf("non-keyring value: installed=%v err=%v", installed, err)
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
	err = tb.ScanStored(ctx, "rows/", func(key string, stored []byte) error {
		if strings.Contains(string(stored), want[key]) {
			t.Errorf("record %s is stored in the clear", key)
		}
		pt, derr := tb.Decrypt(append([]byte(nil), stored...))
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
}
