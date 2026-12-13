package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// quicBackupOnly is a backup service with no tenant export or import. The
// tests never call its backup methods.
type quicBackupOnly struct{ service.BackupServicer }

// quicTenantTransfer is a backup service that also exports and imports
// tenants, recording the options each call received.
type quicTenantTransfer struct {
	quicBackupOnly
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
	importErr  error
}

var _ service.TenantTransferServicer = (*quicTenantTransfer)(nil)

func (q *quicTenantTransfer) ExportTenantBundle(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	q.exportOpts = opts
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (q *quicTenantTransfer) ImportTenantBundle(_ context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	q.importOpts = opts
	if q.importErr != nil {
		return nil, q.importErr
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func TestHandleBackupExportTenant_Success(t *testing.T) {
	svc := &quicTenantTransfer{}
	srv := NewServer(nil, nil, "localhost:0", WithBackupService(svc))
	payload, err := proto.Marshal(&pb.BackupExportTenantRequest{TenantId: "acme", KeyProviderId: "software", KeyRef: "tenant.key"})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.handleBackupExportTenant(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleBackupExportTenant: %v", err)
	}
	want := service.ExportTenantOptions{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"}
	if svc.exportOpts != want {
		t.Fatalf("export options = %+v, want %+v", svc.exportOpts, want)
	}
	var out pb.BackupExportTenantResponse
	if err := proto.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	wantResp := &pb.BackupExportTenantResponse{BundleId: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed"), BundleSize: 6}
	if !proto.Equal(&out, wantResp) {
		t.Fatalf("response = %v, want %v", &out, wantResp)
	}
}

func TestHandleBackupImportTenant_Success(t *testing.T) {
	svc := &quicTenantTransfer{}
	srv := NewServer(nil, nil, "localhost:0", WithBackupService(svc))
	payload, err := proto.Marshal(&pb.BackupImportTenantRequest{Bundle: []byte("sealed"), Isolation: "raft", DecryptionKeyRef: "other.key"})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.handleBackupImportTenant(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleBackupImportTenant: %v", err)
	}
	if string(svc.importOpts.Bundle) != "sealed" || svc.importOpts.Isolation != tenant.IsolationRaft || svc.importOpts.DecryptionKeyRef != "other.key" {
		t.Fatalf("import options = %+v, want the request's bundle, rung and key ref", svc.importOpts)
	}
	var out pb.BackupImportTenantResponse
	if err := proto.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	wantResp := &pb.BackupImportTenantResponse{BundleId: "tb-1", TenantId: "acme", Isolation: "raft", Databases: []string{"orders"}}
	if !proto.Equal(&out, wantResp) {
		t.Fatalf("response = %v, want %v", &out, wantResp)
	}
}

func TestHandleBackupImportTenant_RefusedBundle(t *testing.T) {
	refusal := &service.TenantBundleSignatureError{BundleID: "tb-1", Reason: service.TenantBundleUntrustedSigner}
	srv := NewServer(nil, nil, "localhost:0", WithBackupService(&quicTenantTransfer{importErr: refusal}))
	payload, err := proto.Marshal(&pb.BackupImportTenantRequest{Bundle: []byte("x"), Isolation: "prefix"})
	if err != nil {
		t.Fatal(err)
	}
	var got *service.TenantBundleSignatureError
	if _, err := srv.handleBackupImportTenant(context.Background(), payload); !errors.As(err, &got) {
		t.Fatalf("err = %v, want *service.TenantBundleSignatureError", err)
	}
}

func TestHandleBackupTenantTransfer_RefusedRequests(t *testing.T) {
	cases := map[string]struct {
		srv     *Server
		payload []byte
	}{
		"no backup service":      {NewServer(nil, nil, "localhost:0"), nil},
		"backup without tenants": {NewServer(nil, nil, "localhost:0", WithBackupService(quicBackupOnly{})), nil},
		"bad payload":            {NewServer(nil, nil, "localhost:0", WithBackupService(&quicTenantTransfer{})), []byte{0xff, 0xff}},
	}
	for name, tc := range cases {
		if _, err := tc.srv.handleBackupExportTenant(context.Background(), tc.payload); err == nil {
			t.Errorf("%s: export succeeded", name)
		}
		if _, err := tc.srv.handleBackupImportTenant(context.Background(), tc.payload); err == nil {
			t.Errorf("%s: import succeeded", name)
		}
	}
}
