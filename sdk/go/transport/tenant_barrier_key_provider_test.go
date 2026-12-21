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
