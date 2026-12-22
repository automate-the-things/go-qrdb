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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/holderconv"
)

// TestGRPC_TenantBarrierRecovery_NilRequest pins that every tenant recovery
// verb taking a request refuses a nil one as a RequestError naming the verb,
// before it reaches the wire.
func TestGRPC_TenantBarrierRecovery_NilRequest(t *testing.T) {
	tr := connectWireServer(t, nil)
	ctx := context.Background()
	calls := map[string]func() error{
		"TenantBarrierRecoveryOfficerRegister": func() error {
			_, err := tr.TenantBarrierRecoveryOfficerRegister(ctx, nil)
			return err
		},
		"TenantBarrierRecoveryShareClaimBegin": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimBegin(ctx, nil)
			return err
		},
		"TenantBarrierRecoveryShareClaimComplete": func() error {
			_, err := tr.TenantBarrierRecoveryShareClaimComplete(ctx, nil)
			return err
		},
		"TenantBarrierRecoveryGenerate": func() error {
			_, err := tr.TenantBarrierRecoveryGenerate(ctx, nil)
			return err
		},
		"SetTenantRegistration": func() error {
			_, err := tr.SetTenantRegistration(ctx, nil)
			return err
		},
	}
	for name, call := range calls {
		err := call()
		var nre *transport.NilRequestError
		var re *transport.RequestError
		if !errors.As(err, &nre) || !errors.As(err, &re) || re.Method != name {
			t.Errorf("%s(nil) = %v, want a RequestError naming it carrying NilRequestError", name, err)
		}
	}
}

// TestGRPC_TenantBarrierRecoveryGenerate_ThresholdRefused pins that a
// threshold the wire cannot carry is refused client-side as a RequestError
// carrying the ThresholdError.
func TestGRPC_TenantBarrierRecoveryGenerate_ThresholdRefused(t *testing.T) {
	tr := connectWireServer(t, nil)
	for _, threshold := range []int{0, -1} {
		_, err := tr.TenantBarrierRecoveryGenerate(context.Background(), &transport.TenantRecoveryGenerateRequest{TenantID: "acme", Threshold: threshold})
		var re *transport.RequestError
		var terr *holderconv.ThresholdError
		if !errors.As(err, &re) || re.Method != "TenantBarrierRecoveryGenerate" || !errors.As(err, &terr) {
			t.Errorf("TenantBarrierRecoveryGenerate(threshold %d) = %v, want a RequestError carrying ThresholdError", threshold, err)
		}
	}
}

// TestGRPC_TenantBarrierRecoveryOfficerRegister_BadFactorParams pins that
// factor params that cannot be encoded are refused before the wire.
func TestGRPC_TenantBarrierRecoveryOfficerRegister_BadFactorParams(t *testing.T) {
	tr := connectWireServer(t, nil)
	_, err := tr.TenantBarrierRecoveryOfficerRegister(context.Background(), &transport.TenantOfficerRegisterRequest{
		TenantID: "acme",
		Username: "rec-1",
		Factors:  []transport.HolderFactorEnrolment{{Name: "fido2", Params: map[string]any{"x": make(chan int)}}},
	})
	var fpErr *holderconv.FactorParamsError
	if !errors.As(err, &fpErr) || fpErr.Factor != "fido2" {
		t.Errorf("TenantBarrierRecoveryOfficerRegister(unencodable params) = %v, want a FactorParamsError for fido2", err)
	}
}
