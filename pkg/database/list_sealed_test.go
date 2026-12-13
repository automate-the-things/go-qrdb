package database

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// sealedListing is a manager whose catalog keeps the system tenant's
// records in the system store and tenant iso's in iso's home, which a test
// can seal. Every record resolves to a binding with a store of its own on
// disk: sysdb (node barrier, Pebble), isodb (iso's barrier, Pebble) and
// mem (memory).
type sealedListing struct {
	m              *Manager
	homes          *sealableHomes
	sysPeb, isoPeb string
}

func newSealedListing(t *testing.T) *sealedListing {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	sys, iso := filepath.Join(root, "sys"), filepath.Join(root, "iso")
	mkdirs(t, filepath.Join(sys, "pebble"), filepath.Join(iso, "pebble"))
	f := &migrationFactory{bindings: map[string]*Binding{
		"sysdb": {Database: "sysdb", Backend: BackendPebble, DataRoot: sys, Encryptor: EncryptorNode},
		"isodb": {TenantID: "iso", Database: "isodb", Backend: BackendPebble, DataRoot: iso, Encryptor: EncryptorTenant},
		"mem":   {Database: "mem", Backend: BackendMemory},
	}}
	m := newDescribingManager(t, f)
	homes := &sealableHomes{
		isolatedHomes: isolatedHomes{homes: map[string]kvstore.KVStore{"iso": kvstore.NewMemoryKVStore()}},
		sealed:        map[string]bool{},
	}
	cat, err := NewKVCatalog(kvstore.NewMemoryKVStore(), homes)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	for _, meta := range []DatabaseMeta{
		{Name: "sysdb", Incarnation: "i-sysdb", Backend: BackendPebble},
		{TenantID: "iso", Name: "isodb", Incarnation: "i-isodb", Backend: BackendPebble},
		{Name: "mem", Incarnation: "i-mem", Backend: BackendMemory},
	} {
		if err := cat.Create(ctx, meta); err != nil {
			t.Fatalf("record %s/%s: %v", meta.TenantID, meta.Name, err)
		}
	}
	return &sealedListing{m: m, homes: homes, sysPeb: filepath.Join(sys, "pebble"), isoPeb: filepath.Join(iso, "pebble")}
}

// wantSkippedIso fails t unless err is the *TenantsSkippedError naming iso.
func wantSkippedIso(t *testing.T, what string, err error) {
	t.Helper()
	var skipped *TenantsSkippedError
	if !errors.As(err, &skipped) || len(skipped.Tenants) != 1 || skipped.Tenants[0].TenantID != "iso" {
		t.Fatalf("%s err = %v, want *TenantsSkippedError naming iso", what, err)
	}
	if !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("%s err = %v, want it to match tenant.ErrTenantSealed", what, err)
	}
}

func recordNames(metas []DatabaseMeta) []string {
	var out []string
	for _, meta := range metas {
		out = append(out, meta.TenantID+"/"+meta.Name)
	}
	return out
}

// TestListRecords_SealedTenantIsATypedPartialResult pins listRecords'
// contract: with no tenant sealed every record is listed with no error;
// with iso sealed the other tenants' records come back together with the
// *TenantsSkippedError, never as a complete listing.
func TestListRecords_SealedTenantIsATypedPartialResult(t *testing.T) {
	ctx := context.Background()
	s := newSealedListing(t)

	metas, err := s.m.ListRecords(ctx)
	if err != nil {
		t.Fatalf("ListRecords unsealed: %v", err)
	}
	if got, want := recordNames(metas), []string{"/mem", "/sysdb", "iso/isodb"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ListRecords unsealed = %v, want %v", got, want)
	}

	s.homes.sealed["iso"] = true
	metas, err = s.m.ListRecords(ctx)
	wantSkippedIso(t, "ListRecords", err)
	if got, want := recordNames(metas), []string{"/mem", "/sysdb"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ListRecords sealed = %v, want the partial list %v", got, want)
	}
}

// TestRecordBindings_RefusesOnSealedTenant: a caller that rewrites every
// database's store gets no partial list of bindings.
func TestRecordBindings_RefusesOnSealedTenant(t *testing.T) {
	ctx := context.Background()
	s := newSealedListing(t)

	bindings, err := s.m.RecordBindings(ctx)
	if err != nil || len(bindings) != 3 {
		t.Fatalf("RecordBindings unsealed = %d bindings, %v; want 3", len(bindings), err)
	}

	s.homes.sealed["iso"] = true
	bindings, err = s.m.RecordBindings(ctx)
	wantSkippedIso(t, "RecordBindings", err)
	if bindings != nil {
		t.Fatalf("RecordBindings sealed = %v, want no partial list", bindings)
	}
}

// TestEncryptedStoreDirs_RefuseOnSealedTenant: neither the node nor a
// tenant encryption migration runs over a partial list of stores (both go
// through migrationBindings).
func TestEncryptedStoreDirs_RefuseOnSealedTenant(t *testing.T) {
	ctx := context.Background()
	s := newSealedListing(t)

	pebbleDirs, fileDirs, err := NodeEncryptedStoreDirs(ctx, s.m, "")
	if err != nil || !reflect.DeepEqual(pebbleDirs, []string{s.sysPeb}) || fileDirs != nil {
		t.Fatalf("NodeEncryptedStoreDirs unsealed = %v, %v, %v; want [%s]", pebbleDirs, fileDirs, err, s.sysPeb)
	}
	pebbleDirs, fileDirs, err = TenantEncryptedStoreDirs(ctx, s.m, "iso")
	if err != nil || !reflect.DeepEqual(pebbleDirs, []string{s.isoPeb}) || fileDirs != nil {
		t.Fatalf("TenantEncryptedStoreDirs unsealed = %v, %v, %v; want [%s]", pebbleDirs, fileDirs, err, s.isoPeb)
	}

	s.homes.sealed["iso"] = true
	pebbleDirs, fileDirs, err = NodeEncryptedStoreDirs(ctx, s.m, "")
	wantSkippedIso(t, "NodeEncryptedStoreDirs", err)
	if pebbleDirs != nil || fileDirs != nil {
		t.Fatalf("NodeEncryptedStoreDirs sealed = %v, %v; want no partial list", pebbleDirs, fileDirs)
	}
	for _, id := range []string{"iso", "acme"} {
		pebbleDirs, fileDirs, err = TenantEncryptedStoreDirs(ctx, s.m, id)
		wantSkippedIso(t, "TenantEncryptedStoreDirs "+id, err)
		if pebbleDirs != nil || fileDirs != nil {
			t.Fatalf("TenantEncryptedStoreDirs %s sealed = %v, %v; want no partial list", id, pebbleDirs, fileDirs)
		}
	}
}

// TestNodeMemoryDatabases_RefusesOnSealedTenant: the memory databases a
// sealed tenant holds are unknown, so no partial list is returned.
func TestNodeMemoryDatabases_RefusesOnSealedTenant(t *testing.T) {
	ctx := context.Background()
	s := newSealedListing(t)

	names, err := NodeMemoryDatabases(ctx, s.m)
	if err != nil || !reflect.DeepEqual(names, []string{"/mem"}) {
		t.Fatalf("NodeMemoryDatabases unsealed = %v, %v; want [/mem]", names, err)
	}

	s.homes.sealed["iso"] = true
	names, err = NodeMemoryDatabases(ctx, s.m)
	wantSkippedIso(t, "NodeMemoryDatabases", err)
	if names != nil {
		t.Fatalf("NodeMemoryDatabases sealed = %v, want no partial list", names)
	}
}
