package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The REST restore endpoint is an online entry point: it marks every
// request Online, so a standalone node refuses a full restore through it,
// and the refusal answers 409 (FailedPrecondition).
func TestHandleRestoreBackup_MarksTheRequestOnline(t *testing.T) {
	svc := newStubBackupService()
	var got service.RestoreOptions
	svc.restoreFn = func(_ context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
		got = opts
		return nil, &service.BackupFullRestoreOnlineError{BackupID: opts.BackupID}
	}
	s := newBackupServer(t, svc)
	req := httptest.NewRequest(http.MethodPost, "/v1/backups/restore", strings.NewReader(`{"backup_id":"bkp-1"}`))
	rec := httptest.NewRecorder()
	s.handleRestoreBackup(rec, req)
	if !got.Online {
		t.Fatal("the REST restore request reached the service without Online set")
	}
	assertStatus(t, rec, http.StatusConflict)
}
