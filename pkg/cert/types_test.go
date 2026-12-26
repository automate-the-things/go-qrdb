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

package cert

import (
	"encoding/json"
	"testing"
	"time"
)

func TestCertRecord_JSONRoundTrip(t *testing.T) {
	now := time.Date(2026, 3, 15, 10, 30, 0, 0, time.UTC)
	rec := &CertRecord{
		Serial:    "abc123def456",
		Username:  "alice",
		TenantID:  "tenant-1",
		IssuedAt:  now,
		ExpiresAt: now.Add(8760 * time.Hour),
		Revoked:   false,
	}

	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded CertRecord
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.Serial != rec.Serial {
		t.Errorf("Serial: got %q, want %q", decoded.Serial, rec.Serial)
	}
	if decoded.Username != rec.Username {
		t.Errorf("Username: got %q, want %q", decoded.Username, rec.Username)
	}
	if decoded.TenantID != rec.TenantID {
		t.Errorf("TenantID: got %q, want %q", decoded.TenantID, rec.TenantID)
	}
	if !decoded.IssuedAt.Equal(rec.IssuedAt) {
		t.Errorf("IssuedAt: got %v, want %v", decoded.IssuedAt, rec.IssuedAt)
	}
	if !decoded.ExpiresAt.Equal(rec.ExpiresAt) {
		t.Errorf("ExpiresAt: got %v, want %v", decoded.ExpiresAt, rec.ExpiresAt)
	}
	if decoded.Revoked != rec.Revoked {
		t.Errorf("Revoked: got %v, want %v", decoded.Revoked, rec.Revoked)
	}
}

func TestCertRecord_JSONRoundTrip_Revoked(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rec := &CertRecord{
		Serial:    "revoked-serial",
		Username:  "bob",
		TenantID:  "org-42",
		IssuedAt:  now,
		ExpiresAt: now.Add(24 * time.Hour),
		Revoked:   true,
	}

	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded CertRecord
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if !decoded.Revoked {
		t.Error("expected Revoked to be true after round-trip")
	}
	if decoded.TenantID != "org-42" {
		t.Errorf("TenantID: got %q, want %q", decoded.TenantID, "org-42")
	}
}

func TestCertRecord_JSONFields(t *testing.T) {
	rec := &CertRecord{
		Serial:    "s1",
		Username:  "u1",
		TenantID:  "t1",
		IssuedAt:  time.Now().UTC(),
		ExpiresAt: time.Now().UTC().Add(time.Hour),
		Revoked:   true,
	}

	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("Unmarshal to map: %v", err)
	}

	expectedFields := []string{"serial", "username", "tenantID", "issuedAt", "expiresAt", "revoked"}
	for _, field := range expectedFields {
		if _, ok := raw[field]; !ok {
			t.Errorf("expected JSON field %q not found", field)
		}
	}
}
