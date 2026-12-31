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
