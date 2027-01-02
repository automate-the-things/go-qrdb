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

package transport

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestTenantBarrierKeyProvider_AttemptedAtOmittedWhenAbsent: a marker-only
// status, with no recorded attempt, encodes no attempt time and decodes
// back to the zero time; a recorded time round-trips.
func TestTenantBarrierKeyProvider_AttemptedAtOmittedWhenAbsent(t *testing.T) {
	data, err := json.Marshal(TenantBarrierKeyProvider{Outcome: "statement-missing"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(data), "attempted_at") {
		t.Fatalf("marker-only status = %s, want no attempted_at", data)
	}
	var back TenantBarrierKeyProvider
	if err := json.Unmarshal(data, &back); err != nil || !back.AttemptedAt.IsZero() {
		t.Fatalf("decoded = %+v, %v, want the zero time", back, err)
	}

	at := time.Date(2026, 12, 17, 8, 4, 5, 0, time.UTC)
	data, err = json.Marshal(TenantBarrierKeyProvider{Outcome: "released", AttemptedAt: at})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if err := json.Unmarshal(data, &back); err != nil || !back.AttemptedAt.Equal(at) {
		t.Fatalf("decoded = %+v, %v, want attempted at %v", back, err, at)
	}
}
