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

package rest

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lock"
)

// TestWriteErrorJSON_LockOutcomesCarryTheRefusal pins that each typed lock
// outcome leaves the REST server with its status, its reason and metadata
// that rebuild the error -- key, holder and tokens included.
func TestWriteErrorJSON_LockOutcomesCarryTheRefusal(t *testing.T) {
	tests := []struct {
		name    string
		err     interface{ Metadata() map[string]string }
		status  int
		reason  string
		rebuild func(map[string]string) any
	}{
		{
			name: "held", err: &lock.LockHeldError{Key: "k", HolderID: "h"},
			status: http.StatusConflict, reason: lock.ReasonLockHeld,
			rebuild: func(md map[string]string) any { return lock.LockHeldFromMetadata(md) },
		},
		{
			name: "not holder", err: &lock.NotLockHolderError{Key: "k", ExpectedToken: 3, ActualToken: 4},
			status: http.StatusForbidden, reason: lock.ReasonNotLockHolder,
			rebuild: func(md map[string]string) any { return lock.NotLockHolderFromMetadata(md) },
		},
		{
			name: "not found", err: &lock.LockNotFoundError{Key: "k"},
			status: http.StatusNotFound, reason: lock.ReasonLockNotFound,
			rebuild: func(md map[string]string) any { return lock.LockNotFoundFromMetadata(md) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.err.(error)
			rec := httptest.NewRecorder()
			writeErrorJSON(rec, mapHTTPError(err), err)

			if rec.Code != tt.status {
				t.Fatalf("status = %d, want %d", rec.Code, tt.status)
			}
			body := decodeErrorBody(t, rec)
			if body.Code != tt.reason || body.Error != err.Error() {
				t.Fatalf("body = %+v; want code %s and the message", body, tt.reason)
			}
			if got := tt.rebuild(body.Metadata); !reflect.DeepEqual(got, tt.err) {
				t.Fatalf("metadata rebuilds %#v, want %#v", got, tt.err)
			}
		})
	}
}
