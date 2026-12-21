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

package rest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// keyOutcomeUnsealSvc answers every tenant unseal with err.
type keyOutcomeUnsealSvc struct {
	tenant.TenantServicer
	err error
}

func (s keyOutcomeUnsealSvc) TenantBarrierUnseal(context.Context, string, []byte) error {
	return s.err
}

// TestRESTRoundTrip_TenantBarrierUnseal_KeyOutcomesTyped: an unseal the key
// provider refused, or could not answer, reaches a REST client through the
// real server as the typed outcome -- errors.Is with its sentinel and
// BarrierKeyOutcomeOf answer as they do in-process -- naming the barrier and
// never the provider's reason.
func TestRESTRoundTrip_TenantBarrierUnseal_KeyOutcomesTyped(t *testing.T) {
	for _, tc := range []struct {
		want     seal.BarrierKeyOutcome
		sentinel error
		served   error
	}{
		{seal.BarrierKeyRefused, seal.ErrBarrierKeyRefused, &tenant.BarrierError{TenantID: "acme", Op: "strategy",
			Err: &seal.BarrierKeyRefusedError{Barrier: "acme", Reason: "policy says no"}}},
		{seal.BarrierKeyUnavailable, seal.ErrBarrierKeyUnavailable, &tenant.BarrierError{TenantID: "acme", Op: "strategy",
			Err: &seal.BarrierKeyUnavailableError{Barrier: "acme"}}},
	} {
		t.Run(string(tc.want), func(t *testing.T) {
			tr := newTenantRoundTrip(t, keyOutcomeUnsealSvc{TenantServicer: realKVTenants(t), err: tc.served})
			err := tr.TenantBarrierUnseal(context.Background(), &transport.TenantBarrierUnsealRequest{TenantID: "acme", Key: []byte("k")})
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("err = %v (%T), want errors.Is %v", err, err, tc.sentinel)
			}
			if got, ok := seal.BarrierKeyOutcomeOf(err); !ok || got != tc.want {
				t.Fatalf("BarrierKeyOutcomeOf = %q, %v, want %q, true", got, ok, tc.want)
			}
			if refused, ok := errors.AsType[*seal.BarrierKeyRefusedError](err); ok && (refused.Barrier != "acme" || refused.Reason != "") {
				t.Fatalf("refusal = %+v, want barrier acme and no reason", refused)
			}
			if unavailable, ok := errors.AsType[*seal.BarrierKeyUnavailableError](err); ok && unavailable.Barrier != "acme" {
				t.Fatalf("unavailable = %+v, want barrier acme", unavailable)
			}
		})
	}
}
