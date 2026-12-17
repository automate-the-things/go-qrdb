//go:build !integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// stubTransferSessions is a backup service that also serves chunked
// tenant transfers, recording what each call received.
type stubTransferSessions struct {
	*stubTenantTransfer
	readID     string
	readOffset uint64
	beginOpts  service.ImportTenantOptions
	appendSeq  uint64
	appendData []byte
	committed  string
	aborted    string
}

var _ service.TenantTransferSessionServicer = (*stubTransferSessions)(nil)

func (s *stubTransferSessions) BeginTenantExport(_ context.Context, opts service.ExportTenantOptions) (*service.TenantExportBegin, error) {
	s.exportOpts = opts
	return &service.TenantExportBegin{BundleID: "tb-1", Databases: []string{"orders"}, TransferID: "x-1", Size: 5 << 20}, nil
}

func (s *stubTransferSessions) ReadTenantExport(_ context.Context, id string, offset uint64) (*service.TenantExportChunk, error) {
	s.readID, s.readOffset = id, offset
	return &service.TenantExportChunk{Data: []byte("piece"), EOF: true}, nil
}

func (s *stubTransferSessions) BeginTenantImport(_ context.Context, opts service.ImportTenantOptions) (string, error) {
	s.beginOpts = opts
	return "i-1", nil
}

func (s *stubTransferSessions) AppendTenantImport(_ context.Context, id string, seq uint64, data []byte) error {
	if id != "i-1" {
		return &service.TenantTransferNotFoundError{TransferID: id}
	}
	s.appendSeq, s.appendData = seq, data
	return nil
}

func (s *stubTransferSessions) CommitTenantImport(_ context.Context, id string) (*service.TenantImportResult, error) {
	s.committed = id
	return &service.TenantImportResult{BundleID: "tb-1", TenantID: "acme", Isolation: tenant.IsolationRaft, Databases: []string{"orders"}}, nil
}

func (s *stubTransferSessions) AbortTenantImport(_ context.Context, id string) error {
	s.aborted = id
	return nil
}

func postTransfer(h http.HandlerFunc, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
	return rec
}

// TestHandleTenantTransferSessions maps every chunked transfer route onto
// the service and back.
func TestHandleTenantTransferSessions(t *testing.T) {
	svc := &stubTransferSessions{stubTenantTransfer: newTenantTransferStub()}
	s := newBackupServer(t, svc)

	rec := postTransfer(s.handleExportTenant, "/v1/backups/tenant-export", `{"tenant_id":"acme","key_ref":"k"}`)
	assertStatus(t, rec, http.StatusOK)
	var exp exportTenantResponse
	decodeJSON(t, rec, &exp)
	if exp.TransferID != "x-1" || exp.BundleSize != 5<<20 || len(exp.Bundle) != 0 {
		t.Fatalf("export = %+v, want transfer x-1 of 5 MiB and nothing inline", exp)
	}

	rec = postTransfer(s.handleReadTenantExport, "/v1/backups/tenant-export/read", `{"transfer_id":"x-1","offset":7}`)
	assertStatus(t, rec, http.StatusOK)
	var read readTenantExportResponse
	decodeJSON(t, rec, &read)
	if svc.readID != "x-1" || svc.readOffset != 7 || string(read.Data) != "piece" || !read.EOF {
		t.Fatalf("read = %+v (service saw %q@%d)", read, svc.readID, svc.readOffset)
	}

	rec = postTransfer(s.handleBeginTenantImport, "/v1/backups/tenant-import/begin", `{"isolation":"raft","admin_username":"admin"}`)
	assertStatus(t, rec, http.StatusOK)
	var begin tenantImportTransferResponse
	decodeJSON(t, rec, &begin)
	if begin.TransferID != "i-1" || svc.beginOpts.Isolation != tenant.IsolationRaft || svc.beginOpts.FirstAdmin.AdminUsername != "admin" {
		t.Fatalf("begin = %+v, options %+v", begin, svc.beginOpts)
	}

	body, _ := json.Marshal(appendTenantImportRequest{TransferID: "i-1", Seq: 3, Data: []byte("abc")})
	rec = postTransfer(s.handleAppendTenantImport, "/v1/backups/tenant-import/append", string(body))
	assertStatus(t, rec, http.StatusNoContent)
	if svc.appendSeq != 3 || string(svc.appendData) != "abc" {
		t.Fatalf("append saw seq %d data %q", svc.appendSeq, svc.appendData)
	}
	rec = postTransfer(s.handleAppendTenantImport, "/v1/backups/tenant-import/append", `{"transfer_id":"gone","seq":0,"data":"YQ=="}`)
	assertStatus(t, rec, http.StatusNotFound)
	rec = postTransfer(s.handleAppendTenantImport, "/v1/backups/tenant-import/append", `{`)
	assertStatus(t, rec, http.StatusBadRequest)

	rec = postTransfer(s.handleCommitTenantImport, "/v1/backups/tenant-import/commit", `{"transfer_id":"i-1"}`)
	assertStatus(t, rec, http.StatusOK)
	var commit importTenantResponse
	decodeJSON(t, rec, &commit)
	if svc.committed != "i-1" || commit.TenantID != "acme" || commit.Isolation != "raft" {
		t.Fatalf("commit = %+v (service saw %q)", commit, svc.committed)
	}

	rec = postTransfer(s.handleAbortTenantImport, "/v1/backups/tenant-import/abort", `{"transfer_id":"i-1"}`)
	assertStatus(t, rec, http.StatusNoContent)
	if svc.aborted != "i-1" {
		t.Fatalf("abort saw %q", svc.aborted)
	}
}

// TestHandleTenantTransferSessions_Unsupported: a backup service without
// the session side answers the chunked routes 501.
func TestHandleTenantTransferSessions_Unsupported(t *testing.T) {
	s := newBackupServer(t, newTenantTransferStub())
	rec := postTransfer(s.handleReadTenantExport, "/v1/backups/tenant-export/read", `{"transfer_id":"x-1"}`)
	assertStatus(t, rec, http.StatusNotImplemented)
}
