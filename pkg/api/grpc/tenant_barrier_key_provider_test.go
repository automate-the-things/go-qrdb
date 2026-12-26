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
