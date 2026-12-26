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
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// postTx sends body to POST /tx through the server's dispatch and returns
// the recorder and the compares the transaction service received (nil when
// the service was never called).
func postTx(t *testing.T, body string) (*httptest.ResponseRecorder, []service.Compare, bool) {
	t.Helper()
	var got []service.Compare
	called := false
	txSvc := &mockTransactionService{
		executeFn: func(_ context.Context, compares []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
			called = true
			got = compares
			return &service.TransactionResponse{Succeeded: true, Revision: 7}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))
	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec, got, called
}

// TestHandleTransaction_EmptyCompareFieldsDefault proves the documented
// defaults on the handler path: a compare that leaves out target, result or
// both runs as a version compare and an equal compare.
func TestHandleTransaction_EmptyCompareFieldsDefault(t *testing.T) {
	tests := map[string]struct {
		compare    string
		wantTarget service.CompareTarget
		wantResult service.CompareResult
	}{
		"both absent":   {`{"key":"k","version":3}`, service.CompareVersion, service.CompareEqual},
		"both empty":    {`{"key":"k","target":"","result":"","version":3}`, service.CompareVersion, service.CompareEqual},
		"target absent": {`{"key":"k","result":"greater","version":3}`, service.CompareVersion, service.CompareGreater},
		"result absent": {`{"key":"k","target":"mod_revision","mod_revision":3}`, service.CompareModRevision, service.CompareEqual},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			body := `{"compares":[` + tt.compare + `],"success_ops":[{"type":"put","key":"k","value":"v"}],"failure_ops":[]}`
			rec, got, called := postTx(t, body)

			assertStatus(t, rec, http.StatusOK)
			if !called || len(got) != 1 {
				t.Fatalf("transaction service got %d compares (called=%v), want 1", len(got), called)
			}
			if got[0].Target != tt.wantTarget || got[0].Result != tt.wantResult {
				t.Fatalf("compare = target %d result %d, want target %d result %d",
					got[0].Target, got[0].Result, tt.wantTarget, tt.wantResult)
			}
			if string(got[0].Key) != "k" {
				t.Fatalf("compare key = %q, want %q", got[0].Key, "k")
			}
		})
	}
}

// TestHandleTransaction_UnknownNonEmptyCompareRefused proves a non-empty
// target or result that names no compare is refused with 400 and the
// transaction never runs, beside an empty partner field that would default.
func TestHandleTransaction_UnknownNonEmptyCompareRefused(t *testing.T) {
	for name, compare := range map[string]string{
		"unknown target, empty result": `{"key":"k","target":"Version","version":1}`,
		"empty target, unknown result": `{"key":"k","result":"eq","version":1}`,
		"blank target":                 `{"key":"k","target":" ","result":"equal","version":1}`,
	} {
		t.Run(name, func(t *testing.T) {
			body := `{"compares":[` + compare + `],"success_ops":[{"type":"put","key":"k","value":"v"}],"failure_ops":[]}`
			rec, _, called := postTx(t, body)

			assertStatus(t, rec, http.StatusBadRequest)
			if called {
				t.Fatal("transaction ran despite an unknown compare field")
			}
		})
	}
}
