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

package user

import (
	"encoding/json"
	"testing"
	"time"
)

func TestUser_JSONRoundTrip(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	original := &User{
		ID:        9001,
		Username:  "alice",
		TenantID:  "acme",
		RoleIDs:   []string{"admin", "viewer"},
		Lifecycle: LifecycleActive,
		System:    false,
		CreatedAt: now,
		UpdatedAt: now,
	}

	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded User
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.ID != original.ID {
		t.Errorf("ID: got %d, want %d", decoded.ID, original.ID)
	}
	if decoded.Username != original.Username {
		t.Errorf("Username: got %q, want %q", decoded.Username, original.Username)
	}
	if decoded.TenantID != original.TenantID {
		t.Errorf("TenantID: got %q, want %q", decoded.TenantID, original.TenantID)
	}
	if len(decoded.RoleIDs) != 2 {
		t.Fatalf("RoleIDs: got %d, want 2", len(decoded.RoleIDs))
	}
	if decoded.RoleIDs[0] != "admin" || decoded.RoleIDs[1] != "viewer" {
		t.Errorf("RoleIDs: got %v, want [admin viewer]", decoded.RoleIDs)
	}
	if decoded.Lifecycle != original.Lifecycle {
		t.Errorf("Lifecycle: got %q, want %q", decoded.Lifecycle, original.Lifecycle)
	}
	if decoded.System != original.System {
		t.Errorf("System: got %v, want %v", decoded.System, original.System)
	}
}

// Lifecycle is the only account-state field: the removed "enabled" projection
// must not reappear on the wire.
func TestUser_JSONHasNoEnabledKey(t *testing.T) {
	data, err := json.Marshal(&User{ID: 1, Username: "alice", Lifecycle: LifecycleActive})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, ok := raw["enabled"]; ok {
		t.Errorf("marshalled user carries an \"enabled\" key: %s", data)
	}
	if got := string(raw["lifecycle"]); got != `"active"` {
		t.Errorf("lifecycle: got %s, want \"active\"", got)
	}
}

func TestUser_JSONEmptyRoleIDs(t *testing.T) {
	original := &User{
		ID:       9001,
		Username: "bob",
		TenantID: "system",
		RoleIDs:  []string{},
	}

	data, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded User
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.RoleIDs == nil {
		t.Fatal("expected non-nil empty RoleIDs")
	}
	if len(decoded.RoleIDs) != 0 {
		t.Errorf("RoleIDs length: got %d, want 0", len(decoded.RoleIDs))
	}
}

func TestListUsersResponse_JSON(t *testing.T) {
	resp := &ListUsersResponse{
		Users:   []*User{{ID: 1, Username: "alice"}},
		Total:   10,
		HasMore: true,
	}

	data, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded ListUsersResponse
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.Total != 10 {
		t.Errorf("Total: got %d, want 10", decoded.Total)
	}
	if !decoded.HasMore {
		t.Error("expected HasMore=true")
	}
	if len(decoded.Users) != 1 {
		t.Fatalf("Users: got %d, want 1", len(decoded.Users))
	}
	if decoded.Users[0].ID != 1 {
		t.Errorf("Users[0].ID: got %d, want %d", decoded.Users[0].ID, 1)
	}
}

func TestListUsersResponse_EmptyJSON(t *testing.T) {
	resp := &ListUsersResponse{
		Users:   []*User{},
		Total:   0,
		HasMore: false,
	}

	data, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}

	var decoded ListUsersResponse
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}

	if decoded.Total != 0 {
		t.Errorf("Total: got %d, want 0", decoded.Total)
	}
	if decoded.HasMore {
		t.Error("expected HasMore=false")
	}
}
