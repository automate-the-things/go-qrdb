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

package grpc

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
