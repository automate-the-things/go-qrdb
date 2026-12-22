//go:build !integration

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// stubTenantTransfer is a backup service that also exports and imports
// tenants, recording the options each call received.
type stubTenantTransfer struct {
	*stubBackupService
	exportOpts service.ExportTenantOptions
	importOpts service.ImportTenantOptions
	exportErr  error
	importErr  error
	// importDeadline is the deadline ImportTenantBundle's context had.
	importDeadline time.Time
	// exportDeadline is the deadline ExportTenantBundle's or
	// BeginTenantExport's context had.
	exportDeadline time.Time
}

var _ service.TenantTransferServicer = (*stubTenantTransfer)(nil)

func (s *stubTenantTransfer) ExportTenantBundle(ctx context.Context, opts service.ExportTenantOptions) (*service.TenantExportResult, error) {
	s.exportOpts = opts
	s.exportDeadline, _ = ctx.Deadline()
	if s.exportErr != nil {
		return nil, s.exportErr
	}
	return &service.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")}, nil
}

func (s *stubTenantTransfer) ImportTenantBundle(ctx context.Context, opts service.ImportTenantOptions) (*service.TenantImportResult, error) {
	s.importOpts = opts
	s.importDeadline, _ = ctx.Deadline()
	if s.importErr != nil {
		return nil, s.importErr
	}
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: opts.Isolation, Databases: []string{"orders"}}, nil
}

func newTenantTransferStub() *stubTenantTransfer {
	return &stubTenantTransfer{stubBackupService: newStubBackupService()}
}

func TestHandleExportTenant_Success(t *testing.T) {
	svc := newTenantTransferStub()
	s := newBackupServer(t, svc)
	body := `{"tenant_id":"acme","key_provider_id":"software","key_ref":"tenant.key"}`
	rec := httptest.NewRecorder()
	s.handleExportTenant(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-export", strings.NewReader(body)))
	assertStatus(t, rec, http.StatusOK)

	var resp exportTenantResponse
	decodeJSON(t, rec, &resp)
	if resp.BundleID != "tb-1" || !bytes.Equal(resp.Bundle, []byte("sealed")) || len(resp.Databases) != 1 {
		t.Fatalf("response = %+v, want the service's bundle", resp)
	}
	want := service.ExportTenantOptions{TenantID: "acme", KeyProviderID: "software", KeyRef: "tenant.key"}
	if svc.exportOpts != want {
		t.Fatalf("export options = %+v, want %+v", svc.exportOpts, want)
	}
}

func TestHandleImportTenant_Success(t *testing.T) {
	svc := newTenantTransferStub()
	s := newBackupServer(t, svc)
	body, err := json.Marshal(importTenantRequest{Bundle: []byte("sealed"), Isolation: "barrier", DecryptionKeyRef: "other.key"})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.handleImportTenant(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-import", bytes.NewReader(body)))
	assertStatus(t, rec, http.StatusOK)

	var resp importTenantResponse
	decodeJSON(t, rec, &resp)
	if resp.TenantID != "acme" || resp.Isolation != "barrier" || resp.BundleID != "tb-1" {
		t.Fatalf("response = %+v, want tenant acme on barrier", resp)
	}
	if !bytes.Equal(svc.importOpts.Bundle, []byte("sealed")) ||
		svc.importOpts.Isolation != tenant.IsolationBarrier ||
		svc.importOpts.DecryptionKeyRef != "other.key" {
		t.Fatalf("import options = %+v, want the request's bundle, rung and key ref", svc.importOpts)
	}
}

func TestHandleImportTenant_RefusedBundle(t *testing.T) {
	svc := newTenantTransferStub()
	svc.importErr = &service.TenantBundleSignatureError{BundleID: "tb-1", Reason: service.TenantBundleUntrustedSigner}
	s := newBackupServer(t, svc)
	rec := httptest.NewRecorder()
	s.handleImportTenant(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-import", strings.NewReader(`{"bundle":"c2VhbGVk","isolation":"prefix"}`)))
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleTenantTransfer_BadBody(t *testing.T) {
	s := newBackupServer(t, newTenantTransferStub())
	for name, h := range map[string]http.HandlerFunc{"export": s.handleExportTenant, "import": s.handleImportTenant} {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-"+name, strings.NewReader(`bad`)))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", name, rec.Code)
		}
	}
}

func TestHandleTenantTransfer_NotImplemented(t *testing.T) {
	cases := map[string]*Server{
		"no backup service":      NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0"),
		"backup without tenants": newBackupServer(t, newStubBackupService()),
	}
	for name, s := range cases {
		for verb, h := range map[string]http.HandlerFunc{"export": s.handleExportTenant, "import": s.handleImportTenant} {
			rec := httptest.NewRecorder()
			h(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-"+verb, strings.NewReader(`{}`)))
			if rec.Code != http.StatusNotImplemented {
				t.Errorf("%s %s: status = %d, want 501", name, verb, rec.Code)
			}
		}
	}
}
