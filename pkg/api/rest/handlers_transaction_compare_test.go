// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
