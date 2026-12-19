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

package grpc

import (
	"context"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordDecodedPINs swaps the pinDecoded seam for one that keeps every
// buffer sealPIN copies a request PIN into, and restores it on cleanup.
// The tests that use it must not run in parallel: the seam is a package
// variable.
func recordDecodedPINs(t *testing.T) *[][]byte {
	t.Helper()
	var bufs [][]byte
	prev := pinDecoded
	pinDecoded = func(b []byte) { bufs = append(bufs, b) }
	t.Cleanup(func() { pinDecoded = prev })
	return &bufs
}

// assertZeroed fails unless each recorded buffer has the length of the
// PIN it carried and holds only zero bytes.
func assertZeroed(t *testing.T, bufs [][]byte, pins ...string) {
	t.Helper()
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

// TestGRPC_WipesTheDecodedSOPIN drives the rekey and revoke handlers and
// checks that the service still received the right PIN, and that the byte
// copy of each request PIN is zero once the handler has returned.
func TestGRPC_WipesTheDecodedSOPIN(t *testing.T) {
	bufs := recordDecodedPINs(t)
	round := &service.QuorumRoundInfo{Domain: seal.DomainUnseal, Op: seal.OpRekey, Required: 3, NewThreshold: 2, Remove: []string{"erin"}}
	svc := &holderBarrierSvc{
		rekeyStart: func(seal.QuorumDomain, int, seal.FactorPolicy) (*service.QuorumRoundInfo, error) { return round, nil },
		revoke:     func(seal.QuorumDomain, string, int) (*service.QuorumRoundInfo, error) { return round, nil },
	}
	s := &qrdbServiceServer{barrierSvc: svc}

	if _, err := s.BarrierRekeyStart(context.Background(), &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, Policy: "any-enrolled", SoPin: "so-pin-1"}); err != nil {
		t.Fatalf("BarrierRekeyStart: %v", err)
	}
	if _, err := s.BarrierOfficerRevoke(context.Background(), &pb.BarrierOfficerRevokeRequest{Domain: "unseal", Username: "erin", Threshold: 2, SoPin: "so-pin-22"}); err != nil {
		t.Fatalf("BarrierOfficerRevoke: %v", err)
	}
	if len(svc.soPINs) != 2 || svc.soPINs[0] != "so-pin-1" || svc.soPINs[1] != "so-pin-22" {
		t.Fatalf("service saw SO PINs %q, want [so-pin-1 so-pin-22]", svc.soPINs)
	}
	assertZeroed(t, *bufs, "so-pin-1", "so-pin-22")
}
