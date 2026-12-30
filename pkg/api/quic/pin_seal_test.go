// Copyright (c) 2026 Jeremy Hahn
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

package quic

import (
	"context"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

// TestQUIC_WipesTheDecodedSOPIN drives the rekey and revoke frame
// handlers and checks that the service still received the right PIN, and
// that the byte copy of each request PIN is zero once the handler has
// returned. It must not run in parallel: pinDecoded is a package variable.
func TestQUIC_WipesTheDecodedSOPIN(t *testing.T) {
	var bufs [][]byte
	prev := pinDecoded
	pinDecoded = func(b []byte) { bufs = append(bufs, b) }
	t.Cleanup(func() { pinDecoded = prev })

	ctx, _ := quicPeerContext(t)
	svc := &quicHolderSvc{}
	backend := pintest.NewBackend(t)
	if err := backend.SetSOPIN(context.Background(), nil, pintest.Seal(t, "so-pin-1")); err != nil {
		t.Fatal(err)
	}
	s := NewServer(nil, nil, "localhost:0", WithBarrierService(svc), WithPINBackend(backend))

	pins := []string{"so-pin-1", "so-pin-22"}
	if _, err := s.handleBarrierRekeyStart(ctx, mustMarshal(t, &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, Policy: "any-enrolled", SoPin: pins[0]})); err != nil {
		t.Fatalf("rekey-start: %v", err)
	}
	if _, err := s.handleBarrierOfficerRevoke(ctx, mustMarshal(t, &pb.BarrierOfficerRevokeRequest{Domain: "unseal", Username: "erin", SoPin: pins[1]})); err != nil {
		t.Fatalf("officer-revoke: %v", err)
	}
	if len(svc.soPINs) != 2 || svc.soPINs[0] != pins[0] || svc.soPINs[1] != pins[1] {
		t.Fatalf("service saw SO PINs %q, want %q", svc.soPINs, pins)
	}
	if len(bufs) != len(pins) {
		t.Fatalf("recorded %d decoded PIN buffers, want %d", len(bufs), len(pins))
	}
	for i, b := range bufs {
		if len(b) != len(pins[i]) {
			t.Fatalf("buffer %d has length %d, want %d", i, len(b), len(pins[i]))
		}
		for j, c := range b {
			if c != 0 {
				t.Fatalf("buffer %d byte %d = %#x after the handler returned, want 0", i, j, c)
			}
		}
	}
}
