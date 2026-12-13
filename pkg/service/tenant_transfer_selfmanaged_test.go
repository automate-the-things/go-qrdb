package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantTransferStore_RefusesSelfManagedDedicatedImport refuses, before
// any tenant is created, an import onto a dedicated rung whose barrier
// would be self-managed: that barrier is created sealed and uninitialised,
// so nothing could be restored into it until its admin initialises it. The
// refusal names the staged import such a tenant needs.
func TestTenantTransferStore_RefusesSelfManagedDedicatedImport(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE7)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			onboarded := 0
			importer := newTenantExportService(t)
			base := fakeTransferOnboarding(dstTenants)
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), base)
			inner := dstStore.onboarding
			dstStore.onboarding = func() TenantOnboardingServicer {
				return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
					onboarded++
					return inner().OnboardTenant(ctx, req)
				})
			}
			SetTenantTransferStore(importer, dstStore, dstStore)

			_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
			var selfManaged *TenantImportSelfManagedBarrierError
			if !errors.As(err, &selfManaged) || selfManaged.TenantID != "acme" || selfManaged.Isolation != iso {
				t.Fatalf("ImportTenantBundle = %v, want a TenantImportSelfManagedBarrierError for %s", err, iso)
			}
			if !strings.Contains(err.Error(), "staged import") {
				t.Fatalf("refusal %q does not name the staged import", err)
			}
			if onboarded != 0 {
				t.Fatalf("onboarding ran %d times, want the refusal before any create", onboarded)
			}
			if _, err := dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("tenant created (err=%v)", err)
			}

			// With a system-managed barrier the same bundle imports.
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}}); err != nil {
				t.Fatalf("auto-unseal ImportTenantBundle: %v", err)
			}
			if onboarded != 1 {
				t.Fatalf("onboarding ran %d times, want 1", onboarded)
			}
		})
	}
}
