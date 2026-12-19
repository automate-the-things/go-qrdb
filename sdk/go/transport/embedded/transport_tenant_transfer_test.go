package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// embeddedBackupOnly is a backup service with no tenant export or import.
type embeddedBackupOnly struct{ service.BackupServicer }

// embeddedTenantTransfer records the options each tenant call received.
type embeddedTenantTransfer struct {
	embeddedBackupOnly
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
	importErr  error
}

func (e *embeddedTenantTransfer) ExportTenantBundle(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	e.exportOpts = opts
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (e *embeddedTenantTransfer) ImportTenantBundle(_ context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	e.importOpts = opts
	if e.importErr != nil {
		return nil, e.importErr
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func newTenantTransferTransport(t *testing.T, svc service.BackupServicer) *Transport {
	t.Helper()
	var opts []Option
	if svc != nil {
		opts = append(opts, WithBackupService(svc))
	}
	tr, err := New(newMockKVService(), &mockAdminService{}, opts...)
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	return tr
}

func TestTransportTenantTransfer_RoundTrip(t *testing.T) {
	svc := &embeddedTenantTransfer{}
	tr := newTenantTransferTransport(t, svc)
	exported, err := tr.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	want := service.ExportTenantOptions{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"}
	if svc.exportOpts != want {
		t.Fatalf("export options = %+v, want %+v", svc.exportOpts, want)
	}
	imported, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: exported.Bundle, Isolation: "volume", DecryptionKeyRef: "other.key"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if string(svc.importOpts.Bundle) != "sealed" || svc.importOpts.Isolation != tenant.IsolationVolume || svc.importOpts.DecryptionKeyRef != "other.key" {
		t.Fatalf("import options = %+v, want the exported bundle on volume", svc.importOpts)
	}
	if imported.TenantID != "acme" || imported.Isolation != "volume" {
		t.Fatalf("result = %+v, want tenant acme on volume", imported)
	}
}

func TestTransportTenantTransfer_Refused(t *testing.T) {
	refusal := &service.TenantBundleSignatureError{BundleID: "tb-1", Reason: service.TenantBundleUntrustedSigner}
	tr := newTenantTransferTransport(t, &embeddedTenantTransfer{importErr: refusal})
	var got *service.TenantBundleSignatureError
	if _, err := tr.ImportTenant(context.Background(), &transport.TenantImportRequest{Isolation: "prefix"}); !errors.As(err, &got) {
		t.Fatalf("err = %v, want *service.TenantBundleSignatureError", err)
	}
}

func TestTransportTenantTransfer_NoService(t *testing.T) {
	for name, svc := range map[string]service.BackupServicer{"no backup service": nil, "backup without tenants": embeddedBackupOnly{}} {
		tr := newTenantTransferTransport(t, svc)
		var nse *NilServiceError
		if _, err := tr.ExportTenant(context.Background(), nil); !errors.As(err, &nse) {
			t.Errorf("%s: export err = %v, want *NilServiceError", name, err)
		}
		if _, err := tr.ImportTenant(context.Background(), nil); !errors.As(err, &nse) {
			t.Errorf("%s: import err = %v, want *NilServiceError", name, err)
		}
	}
}
