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
	"testing"
	"time"

	tenantpkg "github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantBarrierKeyProviderToProto_AttemptedAt: an outcome with no
// recorded attempt (a marker's) is sent with no attempt time, never the
// zero time's RFC 3339 form; a recorded attempt's time is sent in UTC.
func TestTenantBarrierKeyProviderToProto_AttemptedAt(t *testing.T) {
	marker := tenantBarrierKeyProviderToProto(&tenantpkg.BarrierKeyProviderStatus{Outcome: "statement-missing"})
	if marker == nil || marker.GetOutcome() != "statement-missing" || marker.GetAttemptedAt() != "" {
		t.Fatalf("marker-only status = %+v, want outcome statement-missing and no attempt time", marker)
	}

	at := time.Date(2026, 12, 17, 10, 4, 5, 0, time.FixedZone("x", 2*3600))
	got := tenantBarrierKeyProviderToProto(&tenantpkg.BarrierKeyProviderStatus{Outcome: "released", AttemptedAt: at})
	if got.GetAttemptedAt() != "2026-12-17T08:04:05Z" {
		t.Fatalf("attempted at = %q, want 2026-12-17T08:04:05Z", got.GetAttemptedAt())
	}
}
