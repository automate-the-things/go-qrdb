package service

import (
	"context"
	"errors"
	"sort"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// importAdminRequest names an imported tenant's first admin by a fresh CSR.
func importAdminRequest(t *testing.T) *OnboardTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	return &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}
}

var errInjectedCreate = errors.New("injected database create failure")

// failOnceProvisioner creates through the manager, records the importing
// tenant's status at each create, and fails the first create of failOn.
type failOnceProvisioner struct {
	recordingProvisioner
	tenants  TenantTransferTenants
	failOn   string
	failed   bool
	statuses []tenant.Status
}

func (p *failOnceProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if info, err := p.tenants.GetTenant(ctx, "acme"); err == nil {
		p.statuses = append(p.statuses, info.Status)
	}
	if cfg.Name == p.failOn && !p.failed {
		p.failed = true
		return nil, errInjectedCreate
	}
	return p.recordingProvisioner.CreateForTenant(ctx, cfg)
}

// TestTenantTransferStore_FailedImportRetries fails an import's second
// database restore: the tenant stayed provisioning while its databases
// were written, the rollback drops only the database the import created
// and undoes the tenant create, and the same bundle then imports.
func TestTenantTransferStore_FailedImportRetries(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, _, _ := importTransferFixture(t, deps)

	dstMgr := newTransferManager(t)
	prov := &failOnceProvisioner{recordingProvisioner: recordingProvisioner{mgr: dstMgr}, tenants: deps.Tenants, failOn: "users"}
	onboarding := NewTenantOnboardingService(deps)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: importAdminRequest(t)}

	_, err := importer.ImportTenantBundle(ctx, opts)
	if !errors.Is(err, errInjectedCreate) {
		t.Fatalf("ImportTenantBundle = %v, want the injected create failure", err)
	}
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || importErr.Database != "users" {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportError naming users", err)
	}
	for i, st := range prov.statuses {
		if st != tenant.StatusProvisioning {
			t.Fatalf("restore %d saw the tenant %q, want it provisioning until every restore commits", i, st)
		}
	}
	if len(prov.statuses) != 2 {
		t.Fatalf("restores seen = %d, want 2", len(prov.statuses))
	}
	if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
		t.Fatalf("dropped = %v, want only the database the import created", prov.dropped)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}

	opts.FirstAdmin = importAdminRequest(t)
	imported, err := importer.ImportTenantBundle(ctx, opts)
	if err != nil {
		t.Fatalf("second ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v", imported)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want active", info, err)
	}
	names, _ := dstMgr.TenantDatabases(ctx, "acme")
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); got["u/alice"] != "admin" {
		t.Fatalf("users = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesWithoutUndo refuses an import, before
// any tenant is created, on a tenant service that cannot undo a create: a
// rollback would otherwise have to delete the tenant, which retires its ID.
func TestTenantTransferStore_ImportRefusesWithoutUndo(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE6)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstMgr := newTransferManager(t)
	dstTenants := newFakeTransferTenants()
	onboarded := false
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer {
			return onboardingFunc(func(context.Context, *OnboardTenantRequest) (*OnboardTenantResult, error) {
				onboarded = true
				return nil, errors.New("onboarding must not run")
			})
		}))
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
	var undo *TenantImportUndoUnavailableError
	if !errors.As(err, &undo) {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportUndoUnavailableError", err)
	}
	if onboarded || len(dstTenants.deleted) != 0 {
		t.Fatalf("onboarded=%t deleted=%v, want nothing created and nothing deleted", onboarded, dstTenants.deleted)
	}
}
