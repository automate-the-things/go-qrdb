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

package unix

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestConsumedPIN_ProtoRequestRefusedBeforeIO pins that the generic Request,
// which forwards a protobuf message to conn.Invoke, refuses a message whose
// so_pin or user_pin is a consumed (all-NUL) PIN with
// *transport.ConsumedPINError. The transport has no connection: reaching
// Invoke would panic, so the typed error shows no server call was made.
func TestConsumedPIN_ProtoRequestRefusedBeforeIO(t *testing.T) {
	zero := string(make([]byte, 6))
	cases := []struct {
		name      string
		msg       proto.Message
		wantField string
	}{
		{"/qrdb.v1.BarrierService/BarrierRekeyStart", &pb.BarrierRekeyStartRequest{SoPin: zero}, "SO PIN"},
		{"/qrdb.v1.BarrierService/BarrierInitialize", &pb.BarrierInitializeRequest{SoPin: "so-1234", UserPin: zero}, "user PIN"},
		{"/qrdb.v1.CeremonyService/CeremonyInitialize", &pb.CeremonyInitializeRequest{SoPin: zero, UserPin: "user-1234"}, "SO PIN"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			open := &Transport{config: &transport.Config{}}
			var cErr *transport.ConsumedPINError
			err := open.Request(context.Background(), tc.name, tc.msg, nil)
			if !errors.As(err, &cErr) || cErr.Method != tc.name || cErr.Field != tc.wantField {
				t.Fatalf("Request(%T) = %v, want *ConsumedPINError{%s, %s}", tc.msg, err, tc.name, tc.wantField)
			}
		})
	}
}
