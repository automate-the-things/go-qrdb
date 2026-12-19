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
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// postTxCapture sends body to POST /tx and returns the recorder and what the
// transaction service received; called is false when it never ran.
func postTxCapture(t *testing.T, body string) (rec *httptest.ResponseRecorder, compares []service.Compare, success, failure []service.Op, called bool) {
	t.Helper()
	txSvc := &mockTransactionService{
		executeFn: func(_ context.Context, c []service.Compare, s, f []service.Op) (*service.TransactionResponse, error) {
			called = true
			compares, success, failure = c, s, f
			return &service.TransactionResponse{Succeeded: true, Revision: 7}, nil
		},
	}
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTransaction(txSvc))
	req := httptest.NewRequest(http.MethodPost, "/tx", strings.NewReader(body))
	rec = httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec, compares, success, failure, called
}

// TestHandleTransaction_ValueBase64CarriesBinaryBytes proves a compare's and
// an op's value_base64 reach the transaction service byte for byte, bytes
// that are not valid UTF-8 included, while a plain "value" is read as
// before.
func TestHandleTransaction_ValueBase64CarriesBinaryBytes(t *testing.T) {
	expected := []byte{0x00, 0xff, 0xfe, 0x80, 'a'}
	next := []byte{0x81, 0xa4, 0xff, 0x00}
	enc := base64.StdEncoding.EncodeToString
	body := `{"compares":[{"key":"k","target":"value","result":"equal","value_base64":"` + enc(expected) + `"}],` +
		`"success_ops":[{"type":"put","key":"k","value_base64":"` + enc(next) + `"},{"type":"put","key":"t","value":"text"}],` +
		`"failure_ops":[{"type":"put","key":"f","value_base64":""}]}`

	rec, compares, success, failure, called := postTxCapture(t, body)

	assertStatus(t, rec, http.StatusOK)
	if !called || len(compares) != 1 || len(success) != 2 || len(failure) != 1 {
		t.Fatalf("transaction service got %d compares, %d success ops, %d failure ops (called=%v), want 1, 2, 1",
			len(compares), len(success), len(failure), called)
	}
	if !bytes.Equal(compares[0].Value, expected) {
		t.Fatalf("compare value = %x, want %x", compares[0].Value, expected)
	}
	if !bytes.Equal(success[0].Value, next) {
		t.Fatalf("op value = %x, want %x", success[0].Value, next)
	}
	if string(success[1].Value) != "text" {
		t.Fatalf("plain op value = %q, want %q", success[1].Value, "text")
	}
	if failure[0].Value == nil || len(failure[0].Value) != 0 {
		t.Fatalf("empty value_base64 = %#v, want an empty, non-nil value", failure[0].Value)
	}
}

// TestHandleTransaction_ValueAndValueBase64Refused proves a compare or an op
// that carries both value and value_base64 is refused with 400 before the
// transaction runs, naming which one.
func TestHandleTransaction_ValueAndValueBase64Refused(t *testing.T) {
	both := `"value":"v","value_base64":"AP8="`
	for name, tt := range map[string]struct {
		body  string
		field string
		index int
	}{
		"compare": {
			body:  `{"compares":[{"key":"k","version":0},{"key":"k","target":"value",` + both + `}],"success_ops":[{"type":"put","key":"k","value":"v"}]}`,
			field: "compare", index: 1,
		},
		"success op": {
			body:  `{"compares":[],"success_ops":[{"type":"put","key":"k",` + both + `}]}`,
			field: "op", index: 0,
		},
		"failure op": {
			body:  `{"compares":[],"success_ops":[],"failure_ops":[{"type":"put","key":"a","value":"x"},{"type":"put","key":"k",` + both + `}]}`,
			field: "op", index: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec, _, _, _, called := postTxCapture(t, tt.body)

			assertStatus(t, rec, http.StatusBadRequest)
			if called {
				t.Fatal("transaction ran despite a compare or op carrying both value and value_base64")
			}
			want := (&ConflictingValueEncodingError{Field: tt.field, Index: tt.index}).Error()
			if !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("body = %s, want it to name %q", rec.Body.String(), want)
			}
		})
	}
}

// TestHandleTransaction_ValueBase64NotBase64Refused proves value_base64 that
// is not base64 is refused with 400 and the transaction never runs.
func TestHandleTransaction_ValueBase64NotBase64Refused(t *testing.T) {
	rec, _, _, _, called := postTxCapture(t, `{"success_ops":[{"type":"put","key":"k","value_base64":"not base64!"}]}`)

	assertStatus(t, rec, http.StatusBadRequest)
	if called {
		t.Fatal("transaction ran despite value_base64 that is not base64")
	}
}

// TestJSONToOps_ValueBase64 pins the op conversion POST /batch shares with
// POST /tx: value_base64 is taken byte for byte, and beside a non-empty
// value it is refused with *ConflictingValueEncodingError.
func TestJSONToOps_ValueBase64(t *testing.T) {
	bin := []byte{0xff, 0x00, 0x80}
	ops, err := jsonToOps([]opJSON{{Type: "put", Key: "k", ValueBase64: bin}, {Type: "put", Key: "t", Value: "text"}})
	if err != nil {
		t.Fatalf("jsonToOps: %v", err)
	}
	if !bytes.Equal(ops[0].Value, bin) || string(ops[1].Value) != "text" {
		t.Fatalf("values = %x, %q; want %x, %q", ops[0].Value, ops[1].Value, bin, "text")
	}

	_, err = jsonToOps([]opJSON{{Type: "put", Key: "k", Value: "v", ValueBase64: bin}})
	var conflict *ConflictingValueEncodingError
	if !errors.As(err, &conflict) || conflict.Field != "op" || conflict.Index != 0 {
		t.Fatalf("jsonToOps(both) = %v, want *ConflictingValueEncodingError{op, 0}", err)
	}
}
