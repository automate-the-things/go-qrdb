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

package audit

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestEntry_JSONRoundTrip proves the middleware decision Entry survives a
// marshal/unmarshal cycle with every field intact.
func TestEntry_JSONRoundTrip(t *testing.T) {
	in := Entry{
		Timestamp: time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC),
		TenantID:  "t1",
		Subject:   "alice",
		Action:    "auth.authorize",
		Resource:  "keys:sign",
		Result:    ResultDenied,
		Metadata:  map[string]string{"transport": "rest"},
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out Entry
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.TenantID != in.TenantID || out.Subject != in.Subject ||
		out.Action != in.Action || out.Resource != in.Resource ||
		out.Result != in.Result || out.Metadata["transport"] != "rest" ||
		!out.Timestamp.Equal(in.Timestamp) {
		t.Fatalf("round trip mismatch: %+v", out)
	}
}

// TestEntry_JSONOmitsEmptyMetadata proves empty metadata is omitted from the
// wire form rather than serialized as an empty object.
func TestEntry_JSONOmitsEmptyMetadata(t *testing.T) {
	b, err := json.Marshal(Entry{Subject: "a", Action: "x", Resource: "y", Result: ResultSuccess})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), "metadata") {
		t.Fatalf("empty metadata must be omitted: %s", b)
	}
}

// TestResultConstants pins the wire vocabulary the middleware and every
// audit consumer agree on.
func TestResultConstants(t *testing.T) {
	if ResultSuccess != "success" || ResultDenied != "denied" {
		t.Fatalf("result constants changed: %q %q", ResultSuccess, ResultDenied)
	}
}
