package grpc

import (
	"bytes"
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// backupOnly is a backup service with no tenant export or import. The
// tests never call its backup methods.
type backupOnly struct{ service.BackupServicer }

// mockTenantTransfer is a backup service that also exports and imports
// tenants, recording the options each call received.
type mockTenantTransfer struct {
	backupOnly
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
	importErr  error
}

var _ service.TenantTransferServicer = (*mockTenantTransfer)(nil)

func (m *mockTenantTransfer) ExportTenantBundle(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	m.exportOpts = opts
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (m *mockTenantTransfer) ImportTenantBundle(_ context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	m.importOpts = opts
	if m.importErr != nil {
		return nil, m.importErr
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func TestGRPC_BackupExportTenant_Success(t *testing.T) {
	svc := &mockTenantTransfer{}
	client, cleanup := startTestServerFull(t, WithBackupService(svc))
	defer cleanup()

	resp, err := client.BackupExportTenant(context.Background(), &pb.BackupExportTenantRequest{
		TenantId: "acme", KeyProviderId: "software", KeyRef: "tenant.key",
	})
	if err != nil {
		t.Fatalf("BackupExportTenant: %v", err)
	}
	if resp.GetBundleId() != "tb-1" || !bytes.Equal(resp.GetBundle(), []byte("sealed")) || len(resp.GetDatabases()) != 1 {
		t.Fatalf("response = %v, want the service's bundle", resp)
	}
	want := service.ExportTenantOptions{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"}
	if svc.exportOpts != want {
		t.Fatalf("export options = %+v, want %+v", svc.exportOpts, want)
	}
}

func TestGRPC_BackupImportTenant_Success(t *testing.T) {
	svc := &mockTenantTransfer{}
	client, cleanup := startTestServerFull(t, WithBackupService(svc))
	defer cleanup()

	resp, err := client.BackupImportTenant(context.Background(), &pb.BackupImportTenantRequest{
		Bundle: []byte("sealed"), Isolation: "volume", DecryptionKeyRef: "other.key",
	})
	if err != nil {
		t.Fatalf("BackupImportTenant: %v", err)
	}
	if resp.GetTenantId() != "acme" || resp.GetIsolation() != "volume" {
		t.Fatalf("response = %v, want tenant acme on volume", resp)
	}
	if !bytes.Equal(svc.importOpts.Bundle, []byte("sealed")) ||
		svc.importOpts.Isolation != tenant.IsolationVolume ||
		svc.importOpts.DecryptionKeyRef != "other.key" {
		t.Fatalf("import options = %+v, want the request's bundle, rung and key ref", svc.importOpts)
	}
}

func TestGRPC_BackupImportTenant_RefusedBundle(t *testing.T) {
	svc := &mockTenantTransfer{
		importErr: &service.TenantBundleSignatureError{BundleID: "tb-1", Reason: service.TenantBundleBadSignature},
	}
	client, cleanup := startTestServerFull(t, WithBackupService(svc))
	defer cleanup()

	_, err := client.BackupImportTenant(context.Background(), &pb.BackupImportTenantRequest{Bundle: []byte("x"), Isolation: "prefix"})
	if st, _ := status.FromError(err); st.Code() != codes.InvalidArgument {
		t.Fatalf("code = %s (err %v), want InvalidArgument", st.Code(), err)
	}
}

func TestGRPC_TenantTransfer_NotConfigured(t *testing.T) {
	for name, opts := range map[string][]ServerOption{
		"no backup service":      nil,
		"backup without tenants": {WithBackupService(backupOnly{})},
	} {
		t.Run(name, func(t *testing.T) {
			client, cleanup := startTestServerFull(t, opts...)
			defer cleanup()
			if _, err := client.BackupExportTenant(context.Background(), &pb.BackupExportTenantRequest{TenantId: "acme"}); err == nil {
				t.Fatal("BackupExportTenant succeeded without a tenant transfer service")
			}
			if _, err := client.BackupImportTenant(context.Background(), &pb.BackupImportTenantRequest{Isolation: "prefix"}); err == nil {
				t.Fatal("BackupImportTenant succeeded without a tenant transfer service")
			}
		})
	}
}
