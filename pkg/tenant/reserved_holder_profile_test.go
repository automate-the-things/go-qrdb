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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
)

// The holder certificate profiles are reserved as tenant ids. A certificate
// issued before the ceremony CA set the tenant carries the profile as its
// FIRST OU, which the mTLS authenticator reads as the tenant; a tenant named
// after a profile would be the tenant those certificates authenticate in.

func TestValidateReservedTenantID_HolderProfiles(t *testing.T) {
	for _, id := range []string{holderprofile.Custodian, holderprofile.SecurityOfficer} {
		err := validateReservedTenantID(context.Background(), id)
		var rerr *ReservedTenantIDError
		if !errors.As(err, &rerr) {
			t.Fatalf("%s: expected *ReservedTenantIDError, got %T: %v", id, err, err)
		}
		if rerr.TenantID != id {
			t.Errorf("TenantID = %q, want %q", rerr.TenantID, id)
		}
	}
}

// TestValidateDeletableTenantID_HolderProfiles: the delete path consults the
// same set.
func TestValidateDeletableTenantID_HolderProfiles(t *testing.T) {
	for _, id := range []string{holderprofile.Custodian, holderprofile.SecurityOfficer} {
		var rerr *ReservedTenantIDError
		if err := validateDeletableTenantID(id); !errors.As(err, &rerr) {
			t.Errorf("%s: err = %v; want *ReservedTenantIDError", id, err)
		}
	}
}

// TestValidateReservedTenantID_NearHolderProfilesAreFree: only the exact
// profile names are reserved.
func TestValidateReservedTenantID_NearHolderProfilesAreFree(t *testing.T) {
	for _, id := range []string{"custodians", "acme-custodian", "security-officers"} {
		if err := validateReservedTenantID(context.Background(), id); err != nil {
			t.Errorf("%s: %v; want free", id, err)
		}
	}
}
