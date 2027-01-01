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

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	tenantpkg "github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransport_TenantBarrierUnseal_KeyOutcomesTyped: an unseal the key
// provider refused, or could not answer, reaches a gRPC client as the typed
// outcome -- errors.Is with its sentinel and BarrierKeyOutcomeOf answer as
// they do in-process -- naming the barrier and never the provider's reason.
func TestTransport_TenantBarrierUnseal_KeyOutcomesTyped(t *testing.T) {
	for _, tc := range []struct {
		want     seal.BarrierKeyOutcome
		sentinel error
		served   error
	}{
		{seal.BarrierKeyRefused, seal.ErrBarrierKeyRefused, &tenantpkg.BarrierError{TenantID: "acme", Op: "strategy",
			Err: &seal.BarrierKeyRefusedError{Barrier: "acme", Reason: "policy says no"}}},
		{seal.BarrierKeyUnavailable, seal.ErrBarrierKeyUnavailable, &tenantpkg.BarrierError{TenantID: "acme", Op: "strategy",
			Err: &seal.BarrierKeyUnavailableError{Barrier: "acme"}}},
	} {
		t.Run(string(tc.want), func(t *testing.T) {
			svc := &fakeTenantServicer{unsealFn: func(context.Context, string, []byte) error { return tc.served }}
			tt := newTestTLS(t)
			addr, stop := startTenantBarrierServerTLS(t, svc, tt)
			defer stop()
			tr, cleanup := connectBareTransportTLS(t, addr, tt)
			defer cleanup()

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
