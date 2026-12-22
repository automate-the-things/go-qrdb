//go:build !integration

package rest

import (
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
	// commitDeadline is the deadline CommitTenantImport's context had.
	commitDeadline time.Time
}

var _ service.TenantTransferSessionServicer = (*stubTransferSessions)(nil)

func (s *stubTransferSessions) BeginTenantExport(ctx context.Context, opts service.ExportTenantOptions) (*service.TenantExportBegin, error) {
	s.exportOpts = opts
	s.exportDeadline, _ = ctx.Deadline()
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

func (s *stubTransferSessions) CommitTenantImport(ctx context.Context, id string) (*service.TenantImportResult, error) {
	s.committed = id
	s.commitDeadline, _ = ctx.Deadline()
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

// TestHandleTenantImport_WriteDeadlineCoversTheImport: both routes that
// create a tenant from a bundle move their write deadline past the
// server's WriteTimeout, to the service's import budget plus its failed
// activation cleanup counted from the request's arrival, and bound the
// service call by the same deadline, so a slow import is answered rather
// than reset or cut short partway through its restore.
func TestHandleTenantImport_WriteDeadlineCoversTheImport(t *testing.T) {
	if tenantImportWriteBound <= service.TenantImportTimeout+service.TenantImportUndoTimeout || tenantImportWriteBound <= serverWriteTimeout {
		t.Fatalf("tenantImportWriteBound %v does not cover the import budget %v and its cleanup %v past the WriteTimeout %v",
			tenantImportWriteBound, service.TenantImportTimeout, service.TenantImportUndoTimeout, serverWriteTimeout)
	}
	svc := &stubTransferSessions{stubTenantTransfer: newTenantTransferStub()}
	s := newBackupServer(t, svc)
	arrival := time.Now().Add(-time.Second)
	want := arrival.Add(tenantImportWriteBound)
	for name, tc := range map[string]struct {
		h        http.HandlerFunc
		path     string
		body     string
		deadline func() time.Time
	}{
		"commit": {s.handleCommitTenantImport, "/v1/backups/tenant-import/commit", `{"transfer_id":"i-1"}`, func() time.Time { return svc.commitDeadline }},
		"inline": {s.handleImportTenant, "/v1/backups/tenant-import", `{"bundle":"c2VhbGVk","isolation":"prefix"}`, func() time.Time { return svc.importDeadline }},
	} {
		h := requestStartMiddleware(func() time.Time { return arrival }, tc.h)
		rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body)))
		assertStatus(t, rec.ResponseRecorder, http.StatusOK)
		if !rec.deadline.Equal(want) {
			t.Errorf("%s: write deadline = %v past arrival, want %v", name, rec.deadline.Sub(arrival), tenantImportWriteBound)
		}
		if got := tc.deadline(); !got.Equal(want) {
			t.Errorf("%s: service deadline = %v past arrival, want %v", name, got.Sub(arrival), tenantImportWriteBound)
		}
	}
}

// TestHandleTenantExport_WriteDeadlineCoversTheExport: the export route
// builds the whole bundle before its first byte, inline or chunked, so it
// moves its write deadline past the server's WriteTimeout to cover the
// service's bound, both counted from the request's arrival, and a slow
// export is answered rather than reset after it finished.
func TestHandleTenantExport_WriteDeadlineCoversTheExport(t *testing.T) {
	if tenantExportWriteBound <= backupRequestTimeout || tenantExportWriteBound <= serverWriteTimeout {
		t.Fatalf("tenantExportWriteBound %v does not cover the export budget %v past the WriteTimeout %v",
			tenantExportWriteBound, backupRequestTimeout, serverWriteTimeout)
	}
	arrival := time.Now().Add(-time.Second)
	sessions := &stubTransferSessions{stubTenantTransfer: newTenantTransferStub()}
	inline := newTenantTransferStub()
	for name, tc := range map[string]struct {
		svc      service.BackupServicer
		deadline func() time.Time
	}{
		"chunked": {sessions, func() time.Time { return sessions.exportDeadline }},
		"inline":  {inline, func() time.Time { return inline.exportDeadline }},
	} {
		s := newBackupServer(t, tc.svc)
		h := requestStartMiddleware(func() time.Time { return arrival }, http.HandlerFunc(s.handleExportTenant))
		rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/backups/tenant-export", strings.NewReader(`{"tenant_id":"acme"}`)))
		assertStatus(t, rec.ResponseRecorder, http.StatusOK)
		if want := arrival.Add(tenantExportWriteBound); !rec.deadline.Equal(want) {
			t.Errorf("%s: write deadline = %v past arrival, want %v", name, rec.deadline.Sub(arrival), tenantExportWriteBound)
		}
		if want := arrival.Add(backupRequestTimeout); !tc.deadline().Equal(want) {
			t.Errorf("%s: service deadline = %v past arrival, want %v", name, tc.deadline().Sub(arrival), backupRequestTimeout)
		}
	}
}

// TestHandleTenantTransferSessions_Unsupported: a backup service without
// the session side answers the chunked routes 501.
func TestHandleTenantTransferSessions_Unsupported(t *testing.T) {
	s := newBackupServer(t, newTenantTransferStub())
	rec := postTransfer(s.handleReadTenantExport, "/v1/backups/tenant-export/read", `{"transfer_id":"x-1"}`)
	assertStatus(t, rec, http.StatusNotImplemented)
}
