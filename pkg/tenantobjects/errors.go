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

package tenantobjects

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantSealedError refuses a call for a tenant whose store is sealed or
// cannot be reached on this node. It matches tenant.ErrTenantSealed and
// seal.ErrTenantSealed under errors.Is.
type TenantSealedError struct {
	// TenantID is the tenant the call named.
	TenantID string
	// Err is why the tenant's store cannot be used.
	Err error
}

func (e *TenantSealedError) Error() string {
	msg := "tenantobjects: tenant " + strconv.Quote(e.TenantID) + " is sealed or unreachable"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is one of the two sealed-tenant sentinels.
func (e *TenantSealedError) Is(target error) bool {
	return target == tenant.ErrTenantSealed || target == seal.ErrTenantSealed
}

// Unwrap returns the cause.
func (e *TenantSealedError) Unwrap() error { return e.Err }

// objectKeyError refuses an object key that could name something other than
// one object under its tenant's prefix.
type objectKeyError struct {
	key    string
	reason string
}

func (e *objectKeyError) Error() string {
	return "tenantobjects: object key " + strconv.Quote(e.key) + " refused: " + e.reason
}
