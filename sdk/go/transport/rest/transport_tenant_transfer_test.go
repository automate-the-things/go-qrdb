package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantxfer"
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

func TestRESTExportTenant_ChunkedReadsEveryChunk(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	bundle := []byte("a sealed bundle in chunks")
	var reads []uint64
	rs.handle(exactPath(http.MethodPost, "/v1/backups/tenant-export/read"), func(w http.ResponseWriter, r *http.Request) {
		var req restTenantTransfer
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode read: %v", err)
		}
		if req.TransferID != "tx-1" {
			t.Errorf("read transfer = %q, want tx-1", req.TransferID)
		}
		reads = append(reads, req.Offset)
		end := min(int(req.Offset)+8, len(bundle))
		writeJSON(w, restTenantExportChunk{Data: bundle[req.Offset:end], EOF: end == len(bundle)})
	})
	rs.handle(exactPath(http.MethodPost, "/v1/backups/tenant-export"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, restTenantExport{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "tx-1", BundleSize: uint64(len(bundle))})
	})
	result, err := rt.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if !bytes.Equal(result.Bundle, bundle) || result.BundleID != "tb-1" {
		t.Fatalf("result = %+v, want the reassembled bundle", result)
	}
	if want := []uint64{0, 8, 16, 24}; !slices.Equal(reads, want) {
		t.Errorf("read offsets = %v, want %v", reads, want)
	}
}

func TestRESTExportTenant_ChunkedReadError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/backups/tenant-export/read"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"transfer expired"}`, http.StatusNotFound)
	})
	rs.handle(exactPath(http.MethodPost, "/v1/backups/tenant-export"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, restTenantExport{BundleID: "tb-1", TransferID: "tx-1", BundleSize: 10})
	})
	if _, err := rt.ExportTenant(context.Background(), &transport.TenantExportRequest{TenantID: "acme"}); err == nil {
		t.Fatal("ExportTenant succeeded on a failed read")
	}
}

// restImportServer answers the import transfer routes and records them.
type restImportServer struct {
	calls      []string
	staged     []byte
	failAppend bool
	failCommit bool
}

func (s *restImportServer) install(t *testing.T, rs *routerServer) {
	t.Helper()
	rs.handle(pathPrefix(http.MethodPost, "/v1/backups/tenant-import/"), func(w http.ResponseWriter, r *http.Request) {
		step := strings.TrimPrefix(r.URL.Path, "/v1/backups/tenant-import/")
		s.calls = append(s.calls, step)
		var req restTenantTransfer
		if step != "begin" {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode %s: %v", step, err)
			}
			if req.TransferID != "tx-1" {
				t.Errorf("%s transfer = %q, want tx-1", step, req.TransferID)
			}
		}
		switch step {
		case "begin":
			writeJSON(w, restTenantTransfer{TransferID: "tx-1"})
		case "append":
			if s.failAppend {
				http.Error(w, `{"error":"append refused"}`, http.StatusBadRequest)
				return
			}
			s.staged = append(s.staged, req.Data...)
			writeJSON(w, struct{}{})
		case "commit":
			if s.failCommit {
				http.Error(w, `{"error":"commit refused"}`, http.StatusBadRequest)
				return
			}
			writeJSON(w, transport.TenantImportResult{BundleID: "tb-1", TenantID: "acme"})
		case "abort":
			writeJSON(w, struct{}{})
		default:
			http.NotFound(w, r)
		}
	})
}

func chunkedBundle(t *testing.T) []byte {
	t.Helper()
	bundle := bytes.Repeat([]byte("q"), tenantxfer.ChunkBytes+7)
	if !tenantxfer.Chunked(bundle) {
		t.Fatal("bundle is not chunked")
	}
	return bundle
}

func TestRESTImportTenant_ChunkedBeginAppendCommit(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	srv := &restImportServer{}
	srv.install(t, rs)
	bundle := chunkedBundle(t)
	result, err := rt.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: bundle})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if result.TenantID != "acme" {
		t.Errorf("result = %+v, want tenant acme", result)
	}
	if want := []string{"begin", "append", "append", "commit"}; !slices.Equal(srv.calls, want) {
		t.Errorf("calls = %v, want %v", srv.calls, want)
	}
	if !bytes.Equal(srv.staged, bundle) {
		t.Errorf("staged %d bytes, want the %d byte bundle", len(srv.staged), len(bundle))
	}
}

func TestRESTImportTenant_ChunkedAppendFailureAborts(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	srv := &restImportServer{failAppend: true}
	srv.install(t, rs)
	if _, err := rt.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: chunkedBundle(t)}); err == nil {
		t.Fatal("ImportTenant succeeded on a failed append")
	}
	if want := []string{"begin", "append", "abort"}; !slices.Equal(srv.calls, want) {
		t.Errorf("calls = %v, want %v", srv.calls, want)
	}
}

func TestRESTImportTenant_ChunkedCommitFailure(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	srv := &restImportServer{failCommit: true}
	srv.install(t, rs)
	if _, err := rt.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: chunkedBundle(t)}); err == nil {
		t.Fatal("ImportTenant succeeded on a failed commit")
	}
	if want := []string{"begin", "append", "append", "commit"}; !slices.Equal(srv.calls, want) {
		t.Errorf("calls = %v, want %v", srv.calls, want)
	}
}

func TestRESTImportTenant_ChunkedBeginFailure(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodPost, "/v1/backups/tenant-import/"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"begin refused"}`, http.StatusBadRequest)
	})
	if _, err := rt.ImportTenant(context.Background(), &transport.TenantImportRequest{Bundle: chunkedBundle(t)}); err == nil {
		t.Fatal("ImportTenant succeeded on a failed begin")
	}
}

func TestRESTBackupCalls_TransportFailures(t *testing.T) {
	rt, rs, srv := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/v1/backups/"), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("not json"))
	})
	if _, err := rt.GetBackup(context.Background(), "b-1"); err == nil {
		t.Error("GetBackup succeeded on an undecodable answer")
	}
	rs.handle(exactPath(http.MethodPost, "/v1/backups/restore"), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"backup_id":"b-1","shards_restored":1,"duration_ms":5,"errors":[{"shard_id":7,"message":"shard offline"}]}`))
	})
	rs.handle(pathPrefix(http.MethodDelete, "/v1/backups/"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":"no such backup"}`, http.StatusNotFound)
	})
	restored, err := rt.RestoreBackup(context.Background(), &transport.RestoreRequest{BackupID: "b-1"})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if len(restored.Errors) != 1 || restored.Errors[0].ShardID != 7 || restored.Errors[0].Message != "shard offline" {
		t.Errorf("restore errors = %+v, want shard 7's failure", restored.Errors)
	}
	if err := rt.DeleteBackup(context.Background(), "b-1"); err == nil {
		t.Error("DeleteBackup succeeded on a 404")
	}
	srv.Close()
	ctx := context.Background()
	if _, err := rt.GetBackup(ctx, "b-1"); err == nil {
		t.Error("GetBackup succeeded with the server gone")
	}
	if err := rt.DeleteBackup(ctx, "b-1"); err == nil {
		t.Error("DeleteBackup succeeded with the server gone")
	}
	if _, err := rt.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b-1"}); err == nil {
		t.Error("RestoreBackup succeeded with the server gone")
	}
	if _, err := rt.ImportTenant(ctx, &transport.TenantImportRequest{Bundle: chunkedBundle(t)}); err == nil {
		t.Error("chunked ImportTenant succeeded with the server gone")
	}
	if _, err := rt.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{TenantID: "acme"}); err == nil {
		t.Error("AddTrustAnchors succeeded with the server gone")
	}
	if _, err := rt.ListTrustAnchors(ctx, "acme"); err == nil {
		t.Error("ListTrustAnchors succeeded with the server gone")
	}
	_ = rt.Close()
	if _, err := rt.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{TenantID: "acme"}); err == nil {
		t.Error("AddTrustAnchors succeeded after Close")
	}
	if _, err := rt.ListTrustAnchors(ctx, "acme"); err == nil {
		t.Error("ListTrustAnchors succeeded after Close")
	}
	if err := rt.RemoveTrustAnchor(ctx, "acme", "fp"); err == nil {
		t.Error("RemoveTrustAnchor succeeded after Close")
	}
}
