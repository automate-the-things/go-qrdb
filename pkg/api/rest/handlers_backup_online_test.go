// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
