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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tagged is a caller-defined request type with the server's PIN json tags:
// it is not one of the SDK's PIN carriers, so only the encoded-body guard
// can see its PINs.
type tagged struct {
	SOPIN   string `json:"so_pin,omitempty"`
	UserPIN string `json:"user_pin,omitempty"`
}

// taggedB64 carries the PINs as []byte under the _b64 keys, which
// encoding/json sends as the base64 of the bytes.
type taggedB64 struct {
	SOPIN   []byte `json:"so_pin_b64,omitempty"`
	UserPIN []byte `json:"user_pin_b64,omitempty"`
}

// taggedUpper carries the SO PIN under an upper-case json tag; the server's
// encoding/json decode matches SO_PIN to its so_pin field case-insensitively.
type taggedUpper struct {
	SOPIN string `json:"SO_PIN,omitempty"`
}

// TestRequest_ConsumedPINAnyJSONForm pins that REST Request refuses a
// consumed (all-zero) PIN in every payload form json.Marshal turns into a
// JSON object with so_pin/user_pin (plain or _b64), returning
// *transport.ConsumedPINError with no request reaching the server, and that
// a live PIN in the same forms is sent.
func TestRequest_ConsumedPINAnyJSONForm(t *testing.T) {
	zero := string(make([]byte, 6))
	cases := []struct {
		name      string
		consumed  any
		live      any
		wantField string
	}{
		{"map[string]string so_pin", map[string]string{"so_pin": zero}, map[string]string{"so_pin": "123456"}, "SO PIN"},
		{"map[string]string user_pin", map[string]string{"user_pin": zero}, map[string]string{"user_pin": "1234"}, "user PIN"},
		{"json.RawMessage", json.RawMessage(`{"so_pin":"\u0000\u0000\u0000\u0000"}`), json.RawMessage(`{"so_pin":"1234"}`), "SO PIN"},
		{"tagged struct", tagged{UserPIN: zero}, tagged{UserPIN: "1234"}, "user PIN"},
		{"pointer to tagged struct", &tagged{SOPIN: zero}, &tagged{SOPIN: "123456"}, "SO PIN"},
		{"[]byte under so_pin_b64", &taggedB64{SOPIN: make([]byte, 6)}, &taggedB64{SOPIN: []byte("123456")}, "SO PIN"},
		{"[]byte under user_pin_b64", taggedB64{UserPIN: make([]byte, 4)}, taggedB64{UserPIN: []byte("1234")}, "user PIN"},
		{"json.RawMessage SO_PIN", json.RawMessage(`{"SO_PIN":"\u0000\u0000\u0000\u0000"}`), json.RawMessage(`{"SO_PIN":"1234"}`), "SO PIN"},
		{"json.RawMessage User_Pin", json.RawMessage(`{"User_Pin":"\u0000\u0000\u0000\u0000"}`), json.RawMessage(`{"User_Pin":"1234"}`), "user PIN"},
		{"map[string]string SO_PIN", map[string]string{"SO_PIN": zero}, map[string]string{"SO_PIN": "123456"}, "SO PIN"},
		{"struct tagged SO_PIN", taggedUpper{SOPIN: zero}, taggedUpper{SOPIN: "123456"}, "SO PIN"},
		{"json.RawMessage consumed then null", json.RawMessage(`{"domain":"unseal","threshold":2,"so_pin":"\u0000\u0000\u0000\u0000","so_pin":null}`), json.RawMessage(`{"domain":"unseal","threshold":2,"so_pin":"1234","so_pin":null}`), "SO PIN"},
		{"json.RawMessage user_pin consumed then null", json.RawMessage(`{"user_pin":"\u0000\u0000\u0000\u0000","user_pin":null}`), json.RawMessage(`{"user_pin":"1234","user_pin":null}`), "user PIN"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(srv.Close)
			rt := newWiredTransport(srv)

			err := rt.Request(context.Background(), "M", tc.consumed, nil)
			var cErr *transport.ConsumedPINError
			if !errors.As(err, &cErr) || cErr.Method != "M" || cErr.Field != tc.wantField {
				t.Fatalf("Request(consumed) = %v, want *ConsumedPINError{M, %s}", err, tc.wantField)
			}
			if n := hits.Load(); n != 0 {
				t.Fatalf("server saw %d requests for a consumed PIN, want 0", n)
			}

			if err := rt.Request(context.Background(), "M", tc.live, nil); err != nil {
				t.Fatalf("Request(live) = %v, want nil", err)
			}
			if n := hits.Load(); n != 1 {
				t.Fatalf("server saw %d requests for a live PIN, want 1", n)
			}
		})
	}
}
