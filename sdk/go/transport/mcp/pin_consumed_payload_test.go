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

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestConsumedPIN_MapRequestRefusedBeforeIO pins that the generic Request,
// which sends map[string]any tool arguments, refuses arguments carrying a
// consumed (all-NUL) PIN -- plain so_pin/user_pin as a string, []byte or
// Secret, or the base64 so_pin_b64/user_pin_b64 the server decodes -- with
// *transport.ConsumedPINError. The transport has no HTTP client: reaching
// callTool would fail, so the typed error shows no server call was made.
func TestConsumedPIN_MapRequestRefusedBeforeIO(t *testing.T) {
	zero := make([]byte, 6)
	zeroB64 := base64.StdEncoding.EncodeToString(zero)
	cases := []struct {
		name      string
		args      map[string]any
		wantField string
	}{
		{"so_pin string", map[string]any{"so_pin": string(zero)}, "SO PIN"},
		{"so_pin bytes", map[string]any{"so_pin": zero}, "SO PIN"},
		{"so_pin secret", map[string]any{"so_pin": transport.Secret(zero)}, "SO PIN"},
		{"so_pin_b64", map[string]any{"domain": "d", "so_pin_b64": zeroB64}, "SO PIN"},
		{"user_pin", map[string]any{"so_pin": "so-1234", "user_pin": string(zero)}, "user PIN"},
		{"user_pin_b64", map[string]any{"so_pin": "so-1234", "user_pin_b64": zeroB64}, "user PIN"},
		// JSON sends a []byte as base64, so a _b64 []byte reaches the
		// server as exactly its bytes.
		{"so_pin_b64 bytes", map[string]any{"domain": "d", "so_pin_b64": make([]byte, 6)}, "SO PIN"},
		{"user_pin_b64 bytes", map[string]any{"so_pin": "so-1234", "user_pin_b64": make([]byte, 6)}, "user PIN"},
		{"user_pin bytes", map[string]any{"so_pin": "so-1234", "user_pin": make([]byte, 6)}, "user PIN"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			open := &Transport{config: &transport.Config{}}
			var cErr *transport.ConsumedPINError
			err := open.Request(context.Background(), "qrdb_barrier_rekey_start", tc.args, nil)
			if !errors.As(err, &cErr) || cErr.Method != "qrdb_barrier_rekey_start" || cErr.Field != tc.wantField {
				t.Fatalf("Request(%v) = %v, want *ConsumedPINError for the %s", tc.name, err, tc.wantField)
			}
		})
	}
}

// TestConsumedPIN_SerializedArgRefusedBeforeIO proves the generic Request
// checks a PIN argument as it goes on the wire: a wiped PIN behind a
// pointer or in a json.RawMessage encodes to an all-NUL string the server
// would accept as a lockout attempt, so the call is refused before any
// tool call reaches the server. A live PIN behind a pointer is sent.
func TestConsumedPIN_SerializedArgRefusedBeforeIO(t *testing.T) {
	wipedSecret := func() *transport.Secret {
		s := transport.Secret("so-1234")
		s.Wipe()
		return &s
	}
	nulString := func() *string {
		s := string(make([]byte, 6))
		return &s
	}
	nulRaw := json.RawMessage(`"\u0000\u0000\u0000\u0000\u0000\u0000"`)
	cases := []struct {
		name      string
		args      map[string]any
		wantField string
	}{
		{"so_pin *Secret wiped", map[string]any{"so_pin": wipedSecret()}, "SO PIN"},
		{"so_pin *string NUL", map[string]any{"so_pin": nulString()}, "SO PIN"},
		{"so_pin RawMessage NUL", map[string]any{"so_pin": nulRaw}, "SO PIN"},
		{"user_pin *Secret wiped", map[string]any{"so_pin": "so-1234", "user_pin": wipedSecret()}, "user PIN"},
		{"user_pin *string NUL", map[string]any{"so_pin": "so-1234", "user_pin": nulString()}, "user PIN"},
		{"user_pin RawMessage NUL", map[string]any{"so_pin": "so-1234", "user_pin": nulRaw}, "user PIN"},
	}
	var reached atomic.Int64
	srv := httptest.NewTLSServer(toolCallCounter(&reached))
	t.Cleanup(srv.Close)
	tr := connectMCP(t, srv.URL+"/mcp", trustingMCP(srv))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var cErr *transport.ConsumedPINError
			err := tr.Request(context.Background(), "qrdb_barrier_rekey_start", tc.args, nil)
			if !errors.As(err, &cErr) || cErr.Method != "qrdb_barrier_rekey_start" || cErr.Field != tc.wantField {
				t.Fatalf("Request(%v) = %v, want *ConsumedPINError for the %s", tc.name, err, tc.wantField)
			}
		})
	}
	if n := reached.Load(); n != 0 {
		t.Fatalf("a consumed PIN reached the server (%d tool calls)", n)
	}

	live := transport.Secret("so-1234")
	err := tr.Request(context.Background(), "qrdb_barrier_rekey_start", map[string]any{"so_pin": &live}, nil)
	var cErr *transport.ConsumedPINError
	if errors.As(err, &cErr) {
		t.Fatalf("Request(live *Secret) = %v, want it sent", err)
	}
	if n := reached.Load(); n != 1 {
		t.Fatalf("live *Secret: %d tool calls, want 1", n)
	}
}
