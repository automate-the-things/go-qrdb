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

package role

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// acmeAdminReadOnly is the ACME-administration / CA-hierarchy read surface —
// the slice every role above User is expected to hold.
var acmeAdminReadOnly = []permission.Permission{
	permission.ACMEAccountsRead, permission.ACMEAccountsList,
	permission.ACMEOrdersRead, permission.ACMEOrdersList,
	permission.ACMEEABRead, permission.ACMEEABList,
	permission.CARead, permission.CAList,
}

// acmeAdminMutating is the ACME-administration / CA-hierarchy write surface —
// the slice reserved for Admin and SO.
var acmeAdminMutating = []permission.Permission{
	permission.ACMEAccountsDisable,
	permission.ACMEEABCreate, permission.ACMEEABDelete,
	permission.CACreate, permission.CAUpdate,
}

// TestBuiltInRoles_ACMEAdminGrantsValidate verifies every ACME-administration
// grant on the built-in roles passes validatePermissions — the same gate
// CreateRole and UpdateRole apply — so the seeded roles are legal.
func TestBuiltInRoles_ACMEAdminGrantsValidate(t *testing.T) {
	all := append(append([]permission.Permission{}, acmeAdminReadOnly...), acmeAdminMutating...)
	if err := validatePermissions(all); err != nil {
		t.Fatalf("validatePermissions: unexpected error %v", err)
	}
}

// TestBuiltInRoles_ACMEAdminRejectsUnregistered is the error-path counterpart:
// a plausible-looking but unregistered near-duplicate of the new vocabulary is
// rejected, so a role can never be seeded with a permission that resolves to
// nothing.
func TestBuiltInRoles_ACMEAdminRejectsUnregistered(t *testing.T) {
	for _, bogus := range []permission.Permission{
		"acme_account:read", // singular resource
		"acme_eab:endorse",  // unregistered action
		"ca:delete",         // unregistered action
		"tenant-ca:create",  // the deleted xkms-local vocabulary
		"certificates:read", // the deleted xkms-local vocabulary
	} {
		if err := validatePermissions([]permission.Permission{bogus}); err == nil {
			t.Errorf("validatePermissions(%q): expected error, got nil", bogus)
		}
	}
}
