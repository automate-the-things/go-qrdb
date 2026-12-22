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

package main

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// printBarrierStatusText renders status as the CLI's text output.
func printBarrierStatusText(t *testing.T, format string, status *transport.TenantBarrierStatusResponse) string {
	t.Helper()
	oldWriter, oldFormat := outputWriter, outputFormat
	t.Cleanup(func() { outputWriter, outputFormat = oldWriter, oldFormat })
	var buf bytes.Buffer
	outputWriter, outputFormat = &buf, format
	if err := printTenantBarrierStatus(status); err != nil {
		t.Fatalf("printTenantBarrierStatus: %v", err)
	}
	return buf.String()
}

// TestPrintTenantBarrierStatus_AttemptedOnlyWhenRecorded: a marker-only
// status, with no recorded provider attempt, prints no attempt time in text
// or JSON; a recorded attempt's time is printed.
func TestPrintTenantBarrierStatus_AttemptedOnlyWhenRecorded(t *testing.T) {
	marker := &transport.TenantBarrierStatusResponse{TenantID: "acme", Sealed: true,
		KeyProvider: &transport.TenantBarrierKeyProvider{Outcome: "statement-missing"}}
	if out := printBarrierStatusText(t, "table", marker); !strings.Contains(out, "statement-missing") || strings.Contains(out, "Attempted:") {
		t.Fatalf("marker-only text = %q, want the outcome and no Attempted line", out)
	}
	if out := printBarrierStatusText(t, "json", marker); strings.Contains(out, "attempted_at") {
		t.Fatalf("marker-only JSON = %s, want no attempted_at", out)
	}

	at := time.Date(2026, 12, 17, 8, 4, 5, 0, time.UTC)
	recorded := &transport.TenantBarrierStatusResponse{TenantID: "acme",
		KeyProvider: &transport.TenantBarrierKeyProvider{Outcome: "released", AttemptedAt: at}}
	if out := printBarrierStatusText(t, "table", recorded); !strings.Contains(out, "Attempted:   2026-12-17T08:04:05Z") {
		t.Fatalf("recorded text = %q, want its Attempted line", out)
	}
}
