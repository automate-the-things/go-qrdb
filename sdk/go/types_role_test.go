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
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// fakeRoleStore is a minimal RoleNameResolver double, used only to pin the
// type alias at compile time.
type fakeRoleStore struct{}

func (fakeRoleStore) GetRoleByName(_ context.Context, tenantID, name string) (*role.Role, error) {
	return nil, &role.RoleNotFoundError{ID: tenantID + "/" + name}
}

func TestSystemRoleID_DerivesUUIDv8(t *testing.T) {
	got := SystemRoleID("acme", role.RoleNameAdmin)

	parsed, err := uuid.Parse(got)
	if err != nil {
		t.Fatalf("%q is not a parseable UUID: %v", got, err)
	}
	if parsed.Version() != 8 {
		t.Errorf("version = %d, want 8 (RFC 9562 §5.8)", parsed.Version())
	}
	if len(got) != 36 {
		t.Errorf("length = %d, want 36 (shape must be unchanged for consumers)", len(got))
	}
}

func TestRoleNameResolver_IsNameResolver(t *testing.T) {
	// A RoleNameResolver is what the SDK asks consumers for.
	var _ RoleNameResolver = fakeRoleStore{}
}
