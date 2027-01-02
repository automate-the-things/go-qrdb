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

// Package tenantobjects stores a tenant's objects through go-objstore.
package tenantobjects

import (
	"context"
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// prefixRoot is the first segment of every backend key this package writes.
const prefixRoot = "t/"

// Prefix returns the start of every backend key of tenantID's objects:
// "t/<escaped tenant id>/". The escape leaves no separator in the id and maps
// two ids to two different segments, so no tenant's prefix starts another's.
//
// The result ends with the separator. objstore.DeletePrefix adds its own, so
// it takes the prefix without the last byte.
func Prefix(tenantID string) string {
	return prefixRoot + escapeTenantID(tenantID) + "/"
}

// escapeTenantID returns id as one path segment that a provider which maps
// keys to file paths cannot read as another segment. Lower-case letters,
// digits, '-', '_' and a '.' inside the id stand as they are; every other
// byte is "%" and two lower-case hex digits. That covers an upper-case letter
// (a file system may fold case) and a '.' at either end ("." and ".." name
// directories, and a file system may drop a last dot). The empty id is a bare
// "%", which no other id gives.
func escapeTenantID(id string) string {
	if id == "" {
		return "%"
	}
	const hexDigits = "0123456789abcdef"
	var b strings.Builder
	b.Grow(len(id))
	for i := range len(id) {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_',
			c == '.' && i > 0 && i < len(id)-1:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&0x0f])
		}
	}
	return b.String()
}

// checkObjectKey refuses, with an *objectKeyError, an empty key and a key with
// a "." or ".." segment: a provider that maps keys to file paths would resolve
// it to another key, which can be another tenant's. A backslash separates
// segments here too, since it does on some file systems.
func checkObjectKey(key string) error {
	if key == "" {
		return &objectKeyError{key: key, reason: "the key is empty"}
	}
	for seg := range strings.FieldsFuncSeq(key, isKeySeparator) {
		if seg == "." || seg == ".." {
			return &objectKeyError{key: key, reason: "a segment is " + seg}
		}
	}
	return nil
}

func isKeySeparator(r rune) bool { return r == '/' || r == '\\' }

// tenantRecords reads what the system store holds about a tenant id. Both
// tenant services of pkg/tenant implement it.
type tenantRecords interface {
	tenant.TombstoneChecker
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// Gate decides whether a call for a tenant's objects may go on. It keeps no
// answer: a tenant sealed or deleted since the last call is refused.
type Gate struct {
	stores  tenant.StoreResolver
	records tenantRecords
}

// newGate returns the gate over the tenants' stores and their records.
func newGate(stores tenant.StoreResolver, records tenantRecords) (*Gate, error) {
	if stores == nil {
		return nil, tenant.ErrNilStore
	}
	if records == nil {
		return nil, tenant.ErrNilTenantServicer
	}
	return &Gate{stores: stores, records: records}, nil
}

// Admit returns nil when tenantID is a registered tenant whose store can be
// used on this node. It refuses
//
//   - an id with no tenant record, with tenant.ErrTenantNotFound;
//   - a deleted tenant, or one whose deletion has begun, with
//     *tenant.TenantDeletedError;
//   - a sealed or unreachable tenant with *TenantSealedError;
//   - any tenant whose record cannot be read, with the read's error.
//
// The record is read before the store is resolved, because the resolver
// answers an id with no record with the shared store.
func (g *Gate) Admit(ctx context.Context, tenantID string) error {
	if err := tenant.ValidateTenantIDShape(tenantID); err != nil {
		return err
	}
	info, err := g.records.GetTenant(ctx, tenantID)
	if err != nil && !errors.Is(err, tenant.ErrTenantNotFound) {
		return err
	}
	// A deletion writes its tombstone before it removes the record, so the
	// tombstone is asked for whether or not a record was found.
	deleted, tombstoneErr := g.records.TenantTombstoned(ctx, tenantID)
	switch {
	case tombstoneErr != nil:
		return tombstoneErr
	case deleted:
		return &tenant.TenantDeletedError{TenantID: tenantID}
	case err != nil:
		return err
	case info.Refusal != nil:
		return &TenantSealedError{TenantID: tenantID, Err: info.Refusal}
	}
	if _, err := g.stores.Resolve(ctx, tenantID); err != nil {
		if errors.Is(err, tenant.ErrTenantSealed) || errors.Is(err, seal.ErrTenantSealed) {
			return &TenantSealedError{TenantID: tenantID, Err: err}
		}
		return err
	}
	return nil
}
