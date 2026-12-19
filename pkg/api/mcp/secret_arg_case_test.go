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

package mcp

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// pinKeyVariants are spellings of the PIN arguments encoding/json would match
// to a so_pin or user_pin struct field: other cases, and "ſ" (U+017F), which
// folds to "s".
var pinKeyVariants = []string{
	"SO_PIN", "So_Pin", "sO_pIn", "ſo_pin", "SO_PIN_B64", "So_Pin_B64",
	"USER_PIN", "User_Pin", "uſer_pin", "USER_PIN_B64",
}

// TestDecodeHolderArgs_PINKeyVariantsNeverReachTheStructDecode pins that no
// case variant of so_pin or user_pin, in either form, reaches the struct
// decode a holder tool runs: the PIN is read through pinArg alone.
func TestDecodeHolderArgs_PINKeyVariantsNeverReachTheStructDecode(t *testing.T) {
	for _, key := range pinKeyVariants {
		t.Run(key, func(t *testing.T) {
			req := buildCallToolRequest(t, "qrdb_barrier_rekey_start", map[string]any{
				"domain": "unseal",
				key:      "MTIzNDU2",
			})
			var in transport.RekeyStartRequest
			if err := decodeHolderArgs("qrdb_barrier_rekey_start", req, &in); err != nil {
				t.Fatalf("decodeHolderArgs: %v", err)
			}
			if in.SOPin != nil {
				t.Fatalf("argument %s reached the struct decode (%d PIN bytes)", key, len(in.SOPin))
			}
			if in.Domain != "unseal" {
				t.Fatalf("Domain = %q, want unseal", in.Domain)
			}
		})
	}
}

// TestArgsWithoutSecrets_EveryCaseVariant pins the ceremony tool's key
// filter: every case variant of each secret argument, in either form, is
// dropped, and every other argument is kept.
func TestArgsWithoutSecrets_EveryCaseVariant(t *testing.T) {
	args := map[string]any{"node_id": "n1", "Secret_B64": "x", "SECRET": "x", "secrets": "kept"}
	for _, key := range pinKeyVariants {
		args[key] = "x"
	}
	got := argsWithoutSecrets(args, ceremonyInitializeSecretArgs...)
	if len(got) != 2 || got["node_id"] != "n1" || got["secrets"] != "kept" {
		keys := make([]string, 0, len(got))
		for k := range got {
			keys = append(keys, k)
		}
		t.Fatalf("argsWithoutSecrets kept %v, want [node_id secrets]", keys)
	}
}

// TestPinArg_RemovesEveryFormAndCase pins that pinArg, once it has read a
// PIN, leaves no form of that argument, in any case, in the request.
func TestPinArg_RemovesEveryFormAndCase(t *testing.T) {
	ctx := context.Background()
	args := map[string]any{"so_pin": "123456", "user_pin": "567890", "domain": "unseal"}
	for _, key := range pinKeyVariants {
		args[key] = "x"
	}
	req := buildCallToolRequest(t, "tool", args)
	so, user, err := initializePINArgs(ctx, req)
	if err != nil {
		t.Fatalf("initializePINArgs: %v", err)
	}
	so.Destroy()
	user.Destroy()
	left := req.GetArguments()
	if len(left) != 1 || left["domain"] != "unseal" {
		keys := make([]string, 0, len(left))
		for k := range left {
			keys = append(keys, k)
		}
		t.Fatalf("request arguments after pinArg = %v, want [domain]", keys)
	}
}
