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
	"sync"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// recordMCPWipePIN replaces wipePIN with one that records every non-empty
// slice it is handed and then wipes it, and returns the recorded slices.
func recordMCPWipePIN(t *testing.T) func() [][]byte {
	t.Helper()
	var mu sync.Mutex
	var got [][]byte
	orig := wipePIN
	wipePIN = func(p transport.Secret) {
		mu.Lock()
		if len(p) > 0 {
			got = append(got, p)
		}
		mu.Unlock()
		orig(p)
	}
	t.Cleanup(func() { wipePIN = orig })
	return func() [][]byte {
		mu.Lock()
		defer mu.Unlock()
		return append([][]byte(nil), got...)
	}
}

// TestMCPTools_WipeDecodedPINs drives every MCP tool that decodes a PIN into
// a transport.Secret, with so_pin and with so_pin_b64, and asserts each
// decoded PIN buffer is all zero once the tool returns (#1809).
func TestMCPTools_WipeDecodedPINs(t *testing.T) {
	const soPIN, userPIN = "so-pin-1", "user-pin-1"
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	holder := func(name string, err error) func(*testing.T) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return func(t *testing.T) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return holderTool(t, barrierHolderTools(&holderSvc{err: err}), name)
		}
	}
	ceremonyTool := func(err error) func(*testing.T) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return func(*testing.T) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			svc := newMockCeremonyService()
			if err != nil {
				svc.initializeFn = func(context.Context, ceremony.CeremonyCA) (*service.CeremonyInitResult, error) {
					return nil, err
				}
			}
			return handleCeremonyInitialize(svc, &mockCeremonyCA{})
		}
	}
	const (
		rekey        = "qrdb_barrier_rekey_start"
		revoke       = "qrdb_barrier_officer_revoke"
		ceremonyName = "qrdb_ceremony_initialize"
	)

	cases := []struct {
		name, tool string
		handler    func(*testing.T) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args       map[string]any
		// pins is the least number of PIN buffers the tool must have
		// handed to wipePIN; wantErr is whether the tool refuses.
		pins    int
		wantErr bool
	}{
		{"rekey start so_pin accepted", rekey, holder(rekey, nil),
			map[string]any{"so_pin": soPIN, "username": "u"}, 1, false},
		{"rekey start so_pin_b64 accepted", rekey, holder(rekey, nil),
			map[string]any{"so_pin_b64": b64(soPIN), "username": "u"}, 1, false},
		{"rekey start PIN refused", rekey, holder(rekey, pin.ErrPINInvalid),
			map[string]any{"so_pin": soPIN, "username": "u"}, 1, true},
		{"rekey start both forms refused", rekey, holder(rekey, nil),
			map[string]any{"so_pin": soPIN, "so_pin_b64": b64(soPIN), "username": "u"}, 0, true},
		{"officer revoke so_pin accepted", revoke, holder(revoke, nil),
			map[string]any{"so_pin": soPIN, "username": "u"}, 1, false},
		{"officer revoke so_pin_b64 accepted", revoke, holder(revoke, nil),
			map[string]any{"so_pin_b64": b64(soPIN), "username": "u"}, 1, false},
		{"officer revoke PIN refused", revoke, holder(revoke, pin.ErrPINInvalid),
			map[string]any{"so_pin_b64": b64(soPIN), "username": "u"}, 1, true},
		{"ceremony initialize so_pin accepted", ceremonyName, ceremonyTool(nil),
			map[string]any{"so_pin": soPIN, "user_pin": userPIN, "admin_generate": true}, 2, false},
		{"ceremony initialize so_pin_b64 accepted", ceremonyName, ceremonyTool(nil),
			map[string]any{"so_pin_b64": b64(soPIN), "user_pin_b64": b64(userPIN), "admin_generate": true}, 2, false},
		{"ceremony initialize PIN refused", ceremonyName, ceremonyTool(pin.ErrPINInvalid),
			map[string]any{"so_pin": soPIN, "user_pin": userPIN, "admin_generate": true}, 2, true},
		{"ceremony initialize secret refused", ceremonyName, ceremonyTool(nil),
			map[string]any{"so_pin": soPIN, "user_pin": userPIN, "secret": "x", "secret_b64": b64("x")}, 2, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorded := recordMCPWipePIN(t)
			result, err := tc.handler(t)(context.Background(), buildCallToolRequest(t, tc.tool, tc.args))
			refused := err != nil || (result != nil && result.IsError)
			if refused != tc.wantErr {
				t.Fatalf("refused = %v (err %v), want %v", refused, err, tc.wantErr)
			}
			got := recorded()
			if len(got) < tc.pins {
				t.Fatalf("wipePIN was handed %d PIN buffers, want at least %d", len(got), tc.pins)
			}
			for _, b := range got {
				assertMCPWiped(t, tc.name, b)
			}
		})
	}
}
