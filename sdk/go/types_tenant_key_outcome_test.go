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
		{transport.ReasonBarrierKeyRefused, ErrBarrierKeyRefused, BarrierKeyRefused},
		{transport.ReasonBarrierKeyUnavailable, ErrBarrierKeyUnavailable, BarrierKeyUnavailable},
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
