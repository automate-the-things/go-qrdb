package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestRESTExportTenant_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var got transport.TenantExportRequest
	rs.handle(pathPrefix(http.MethodPost, "/v1/backups/tenant-export"), func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeJSON(w, transport.TenantExportResult{BundleID: "tb-1", Databases: []string{"orders"}, Bundle: []byte("sealed")})
	})
	result, err := rt.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme", KeyRef: "tenant.key"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if got.TenantID != "acme" || got.KeyRef != "tenant.key" {
		t.Fatalf("request = %+v, want tenant acme with key tenant.key", got)
	}
	if result.BundleID != "tb-1" || !bytes.Equal(result.Bundle, []byte("sealed")) {
		t.Fatalf("result = %+v, want the server's bundle", result)
	}
}

func TestRESTImportTenant_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var got transport.TenantImportRequest
	rs.handle(pathPrefix(http.MethodPost, "/v1/backups/tenant-import"), func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeJSON(w, transport.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: got.Isolation})
	})
	result, err := rt.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: []byte("sealed"), Isolation: "barrier"})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if !bytes.Equal(got.Bundle, []byte("sealed")) || got.Isolation != "barrier" {
		t.Fatalf("request = %+v, want the bundle on barrier", got)
	}
	if result.TenantID != "acme" || result.Isolation != "barrier" {
		t.Fatalf("result = %+v, want tenant acme on barrier", result)
	}
}

func TestRESTTenantTransfer_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodPost, "/v1/backups/tenant-"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"refused"}`, http.StatusBadRequest)
	})
	if _, err := rt.ExportTenant(context.Background(), nil); err == nil {
		t.Error("ExportTenant succeeded on a 400")
	}
	if _, err := rt.ImportTenant(context.Background(), nil); err == nil {
		t.Error("ImportTenant succeeded on a 400")
	}
}

func TestRESTTenantTransfer_AfterClose(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	if _, err := rt.ExportTenant(context.Background(), nil); err == nil {
		t.Error("ExportTenant succeeded after Close")
	}
	if _, err := rt.ImportTenant(context.Background(), nil); err == nil {
		t.Error("ImportTenant succeeded after Close")
	}
}
