// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

//go:build !integration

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

// A full standalone backup that meets a database on a dedicated local store
// refuses with *BackupDedicatedStoreError wrapped in *BackupCreateError: the
// refusal answers 409 (FailedPrecondition), not the 500 an unclassified
// error gets.
func TestHandleCreateBackup_DedicatedStoreRefusalIsConflict(t *testing.T) {
	svc := newStubBackupService()
	svc.createFn = func(_ context.Context, _ service.BackupOptions) (*service.BackupInfo, error) {
		return nil, &service.BackupCreateError{Err: &service.BackupDedicatedStoreError{Unit: "system", Database: "ledger"}}
	}
	s := newBackupServer(t, svc)
	req := httptest.NewRequest(http.MethodPost, "/v1/backups", strings.NewReader(`{"destination":"/tmp"}`))
	rec := httptest.NewRecorder()
	s.handleCreateBackup(rec, req)
	assertStatus(t, rec, http.StatusConflict)
}
