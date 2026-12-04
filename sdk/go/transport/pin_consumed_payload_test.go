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

package transport

import (
	"encoding/base64"
	"errors"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// TestRefuseConsumedPINs_GenericPayloads pins the guard over the payload
// forms a generic Request accepts besides the SDK request types: MCP tool
// arguments and protobuf request messages. A consumed PIN is refused with
// the field it sits in; a live PIN, an empty PIN, a non-PIN field of NULs
// and an undecodable _b64 value pass.
func TestRefuseConsumedPINs_GenericPayloads(t *testing.T) {
	zero := make([]byte, 4)
	zeroB64 := base64.StdEncoding.EncodeToString(zero)
	cases := []struct {
		name      string
		req       any
		wantField string
	}{
		{"map so_pin", map[string]any{"so_pin": string(zero)}, consumedSOPIN},
		{"map so_pin bytes", map[string]any{"so_pin": zero}, consumedSOPIN},
		{"map so_pin_b64", map[string]any{"so_pin_b64": zeroB64}, consumedSOPIN},
		{"map user_pin secret", map[string]any{"user_pin": Secret(zero)}, consumedUserPIN},
		{"map user_pin_b64", map[string]any{"user_pin_b64": zeroB64}, consumedUserPIN},
		{"map live", map[string]any{"so_pin": "1234", "user_pin_b64": base64.StdEncoding.EncodeToString([]byte("5678"))}, ""},
		{"map empty", map[string]any{"so_pin": "", "user_pin_b64": ""}, ""},
		{"map bad b64", map[string]any{"so_pin_b64": "!!"}, ""},
		// JSON sends a []byte as the base64 of its bytes, so the server
		// decodes a _b64 []byte to exactly those bytes.
		{"map so_pin_b64 bytes", map[string]any{"so_pin_b64": make([]byte, 6)}, consumedSOPIN},
		{"map user_pin_b64 bytes", map[string]any{"user_pin_b64": make([]byte, 6)}, consumedUserPIN},
		{"map so_pin_b64 live bytes", map[string]any{"so_pin_b64": []byte("1234")}, ""},
		{"map so_pin_b64 secret", map[string]any{"so_pin_b64": Secret(zeroB64)}, consumedSOPIN},
		{"map user_pin bytes", map[string]any{"user_pin": make([]byte, 6)}, consumedUserPIN},
		{"map user_pin string", map[string]any{"user_pin": string(zero)}, consumedUserPIN},
		{"map user_pin live bytes", map[string]any{"user_pin": []byte("5678")}, ""},
		{"map other key", map[string]any{"secret": string(zero)}, ""},
		{"map nil", map[string]any(nil), ""},
		{"proto so_pin", &pb.BarrierRekeyStartRequest{SoPin: string(zero)}, consumedSOPIN},
		{"proto user_pin", &pb.BarrierInitializeRequest{SoPin: "1234", UserPin: string(zero)}, consumedUserPIN},
		{"proto live", &pb.BarrierInitializeRequest{Secret: zero, SoPin: "1234", UserPin: "5678"}, ""},
		{"proto no pin field", &pb.RequestSnapshotMessage{ShardId: 1}, ""},
		{"proto nil", (*pb.BarrierRekeyStartRequest)(nil), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := RefuseConsumedPINs("M", tc.req)
			if tc.wantField == "" {
				if err != nil {
					t.Fatalf("RefuseConsumedPINs = %v, want nil", err)
				}
				return
			}
			var cErr *ConsumedPINError
			if !errors.As(err, &cErr) || cErr.Method != "M" || cErr.Field != tc.wantField {
				t.Fatalf("RefuseConsumedPINs = %v, want *ConsumedPINError{M, %s}", err, tc.wantField)
			}
		})
	}
}
