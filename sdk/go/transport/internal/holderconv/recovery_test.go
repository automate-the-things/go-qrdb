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

package holderconv

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTenantRecoveryGenerateToPB pins the threshold range check and the
// request shape that crosses the wire.
func TestTenantRecoveryGenerateToPB(t *testing.T) {
	got, err := TenantRecoveryGenerateToPB(&transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: 2, Policy: "p"})
	if err != nil {
		t.Fatalf("TenantRecoveryGenerateToPB: %v", err)
	}
	if got.GetTenantId() != "acme" || got.GetThreshold() != 2 || got.GetPolicy() != "p" {
		t.Errorf("TenantRecoveryGenerateToPB = %+v", got)
	}

	for _, threshold := range []int{0, -1, math.MaxInt32 + 1} {
		got, err := TenantRecoveryGenerateToPB(&transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: threshold})
		var terr *ThresholdError
		if got != nil || !errors.As(err, &terr) || terr.Threshold != threshold {
			t.Fatalf("TenantRecoveryGenerateToPB(threshold %d) = %v, %v; want a ThresholdError", threshold, got, err)
		}
		if !strings.Contains(err.Error(), strconv.Itoa(threshold)) {
			t.Errorf("ThresholdError message %q does not name %d", err.Error(), threshold)
		}
	}
}

// TestRecoveryKeysFromPB pins the share-set shape conversion, including a
// nil response decoding to the zero shape.
func TestRecoveryKeysFromPB(t *testing.T) {
	got := RecoveryKeysFromPB(&pb.BarrierRecoveryKeysResponse{Threshold: 2, Total: 3, ShareCount: 3})
	if *got != (transport.BarrierRecoveryKeysResponse{Threshold: 2, Total: 3, ShareCount: 3}) {
		t.Errorf("RecoveryKeysFromPB = %+v", got)
	}
	if got := RecoveryKeysFromPB(nil); *got != (transport.BarrierRecoveryKeysResponse{}) {
		t.Errorf("RecoveryKeysFromPB(nil) = %+v, want zero", got)
	}
}

// TestTenantBarrierNodesFromPB pins the node list conversion; an empty list
// decodes to nil.
func TestTenantBarrierNodesFromPB(t *testing.T) {
	if got := TenantBarrierNodesFromPB(nil); got != nil {
		t.Errorf("TenantBarrierNodesFromPB(nil) = %v, want nil", got)
	}
	got := TenantBarrierNodesFromPB([]*pb.TenantBarrierNode{{Node: "n1", Endpoints: map[string]string{"grpc": "a:1", "rest": "b:2"}}})
	if len(got) != 1 || got[0].Node != "n1" || len(got[0].Endpoints) != 2 || got[0].Endpoints["rest"] != "b:2" {
		t.Errorf("TenantBarrierNodesFromPB = %+v", got)
	}
}
