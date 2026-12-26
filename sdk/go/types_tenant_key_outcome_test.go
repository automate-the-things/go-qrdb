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

package sdk

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/barrierkeywire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestBarrierKeyOutcome_RemoteRefusalMatchesSDKNames: the error a remote
// transport rebuilds from a provider outcome's structured refusal -- wrapped
// in the transport's RequestError, as gRPC and REST return it -- matches the
// SDK's own names: errors.Is with ErrBarrierKeyRefused and
// ErrBarrierKeyUnavailable, and BarrierKeyOutcomeOf. The gRPC and REST
// round trips themselves are in their transports' tests.
func TestBarrierKeyOutcome_RemoteRefusalMatchesSDKNames(t *testing.T) {
	for _, tc := range []struct {
		reason   string
		sentinel error
		want     BarrierKeyOutcome
	}{
		{barrierkeywire.ReasonRefused, ErrBarrierKeyRefused, BarrierKeyRefused},
		{barrierkeywire.ReasonUnavailable, ErrBarrierKeyUnavailable, BarrierKeyUnavailable},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			typed := transport.RefusalError(tc.reason, barrierkeywire.Metadata("acme"))
			if typed == nil {
				t.Fatalf("RefusalError(%s) = nil, want the typed outcome", tc.reason)
			}
			err := &transport.RequestError{Method: "TenantBarrierUnseal", Err: typed}
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("err = %v, want errors.Is %v", err, tc.sentinel)
			}
			if got, ok := BarrierKeyOutcomeOf(err); !ok || got != tc.want {
				t.Fatalf("BarrierKeyOutcomeOf = %q, %v, want %q, true", got, ok, tc.want)
			}
			if refused, ok := errors.AsType[*BarrierKeyRefusedError](err); ok && refused.Barrier != "acme" {
				t.Fatalf("refusal names barrier %q, want acme", refused.Barrier)
			}
			if unavailable, ok := errors.AsType[*BarrierKeyUnavailableError](err); ok && unavailable.Barrier != "acme" {
				t.Fatalf("unavailable names barrier %q, want acme", unavailable.Barrier)
			}
		})
	}
}
