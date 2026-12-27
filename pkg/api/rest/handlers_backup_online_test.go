//go:build !integration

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

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// untouchedUnits is a standalone node's units that no request may reach: a
// call of any method panics.
type untouchedUnits struct {
	service.StandaloneUnitProvider
}

// A restore request over REST is marked online by the server, and nothing in
// the body clears the mark: a standalone node refuses each of them.
func TestHandleRestoreBackup_MarksTheRequestOnline(t *testing.T) {
	node, err := service.NewBackupService(nil, service.WithStandaloneUnits(untouchedUnits{}))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	for name, body := range map[string]string{
		"plain":               `{"backup_id":"bkp-1"}`,
		"online false":        `{"backup_id":"bkp-1","online":false}`,
		"field name, cleared": `{"backup_id":"bkp-1","Online":false,"Part":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			var got service.RestoreOptions
			var refusal error
			svc := newStubBackupService()
			svc.restoreFn = func(ctx context.Context, opts service.RestoreOptions) (*service.RestoreResult, error) {
				got = opts
				res, err := node.RestoreBackup(ctx, opts)
				refusal = err
				return res, err
			}
			rec := httptest.NewRecorder()
			newBackupServer(t, svc).handleRestoreBackup(rec,
				httptest.NewRequest(http.MethodPost, "/v1/backups/restore", strings.NewReader(body)))

			if !got.Online || got.BackupID != "bkp-1" {
				t.Errorf("service got options %+v, want backup bkp-1 marked online", got)
			}
			var online *service.BackupFullRestoreOnlineError
			if !errors.As(refusal, &online) || online.BackupID != "bkp-1" {
				t.Errorf("RestoreBackup = %v, want *BackupFullRestoreOnlineError for bkp-1", refusal)
			}
			assertStatus(t, rec, mapHTTPError(&service.BackupFullRestoreOnlineError{}))
			if !strings.Contains(rec.Body.String(), "only at boot") {
				t.Errorf("body = %s, want it to say when the restore runs", rec.Body)
			}
		})
	}
}
