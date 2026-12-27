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

package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A provision fence is kept in the tenant metadata store, and a compare
// cannot read another store. So whoever fills a tenant under a fence keeps a
// copy of the fence's exact bytes, the provision stamp, in every other store
// it writes, and each of its writes there carries a compare of that copy. The
// compare is evaluated where the write is applied: once another holder has
// swapped the stamp, a write that was already on its way is refused when it
// arrives. Stamps are never deleted, since a write compared with an absent
// stamp could not tell a finished provision from one that never began.

// provisionStampPrefix is the keyspace of the provision stamps. It is under
// InternalKeyPrefixSystem, which no namespaced view can write, and it is not
// under the prefix of any tenant, so reclaiming a tenant leaves its stamp.
const provisionStampPrefix = InternalKeyPrefixSystem + "tenants-provision-stamp/"

// errEmptyProvisionFence refuses an empty fence. A value compare treats an
// absent key as empty, so a guard on an empty fence would hold in a store
// that was never stamped.
var errEmptyProvisionFence = errors.New("service: a provision fence must not be empty")

// ProvisionStampKey is the key of tenantID's provision stamp, in every store
// that holds one.
func ProvisionStampKey(tenantID string) string { return provisionStampPrefix + tenantID }

// ProvisionStampGuard returns the guard of a write made under fence, the
// exact bytes of tenantID's provision fence: the write applies only while the
// group it goes to is stamped with those bytes (ProvisionStampService.Stamp).
// Attach it with WithWriteGuard; a write it refuses is
// *WriteGuardRefusedError. An empty fence is refused.
//
// It checks no permission: the caller authorises the access first.
func ProvisionStampGuard(tenantID string, fence []byte) (WriteGuard, error) {
	if len(fence) == 0 {
		return WriteGuard{}, &WriteGuardError{Err: errEmptyProvisionFence}
	}
	return NewWriteGuard(Compare{
		Key:    []byte(ProvisionStampKey(tenantID)),
		Target: CompareValue,
		Result: CompareEqual,
		Value:  fence,
	})
}

// cleanupStampHolder marks a provision stamp as a cleanup's.
const cleanupStampHolder = "cleanup"

// heldByCleanup reports whether stamp is the claim of a cleanup.
func heldByCleanup(stamp []byte) bool {
	var holder struct {
		Holder string `json:"holder"`
	}
	return json.Unmarshal(stamp, &holder) == nil && holder.Holder == cleanupStampHolder
}

// takeOver replaces the store's stamp of tenantID with fence, the claim of a
// cleanup, whoever stamped the store before. held is asked after each read
// and before the swap of the bytes read, and answers with an error once
// another cleanup has the fence. A swap of a holder that asked in time but
// arrives after a successor's stamp finds other bytes and is refused; one
// that arrives before it is replaced by the successor. A lost swap is
// therefore read again for as long as fence is held.
func (r stampRecord) takeOver(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	key := ProvisionStampKey(tenantID)
	for {
		current, err := r.read(ctx)
		if err != nil {
			return err
		}
		if bytes.Equal(current, fence) {
			return nil
		}
		if err := held(ctx); err != nil {
			return err
		}
		var stamped bool
		if current == nil {
			stamped, err = r.store.PutIfAbsent(ctx, key, fence)
		} else {
			stamped, err = r.store.CompareAndSwap(ctx, key, current, fence)
		}
		if err != nil || stamped {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// guardEnforcer is a key-value service that reports whether its writes carry
// their context's WriteGuard. See KVService.GuardsEnforced.
type guardEnforcer interface {
	GuardsEnforced() bool
}

// ProvisionStampService stamps one data group with provision fences.
//
// It checks no permission: the caller authorises the access first.
type ProvisionStampService struct {
	kv ReclaimKV
}

// NewProvisionStampService returns the stamp service of the data group kv
// writes. kv is the group's raw key-value service, not a namespaced view.
func NewProvisionStampService(kv ReclaimKV) *ProvisionStampService {
	return &ProvisionStampService{kv: kv}
}

// Stamp stamps the group with fence, the exact bytes of tenantID's provision
// fence. A holder calls it before its first read or write in the group. It
// replaces the stamp it reads and no other: when another holder stamps the
// group in between, that stamp stays and the call returns
// *tenant.ProvisionSupersededError. Stamping the same bytes again succeeds,
// so a call whose outcome is unknown can be repeated. The stamp of a cleanup
// is replaced only by another cleanup's: a create that lost its fence gets
// *tenant.ProvisionSupersededError.
//
// It returns *tenant.ProvisionFenceUnavailableError, and writes nothing, when
// the group does not enforce write guards or its service cannot report that
// it does: a write there would be proposed without its compare.
//
// It checks no permission: the caller authorises the access first.
func (s *ProvisionStampService) Stamp(ctx context.Context, tenantID string, fence []byte) error {
	if len(fence) == 0 {
		return &WriteGuardError{Err: errEmptyProvisionFence}
	}
	if g, ok := s.kv.(guardEnforcer); !ok || !g.GuardsEnforced() {
		return &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	key := ProvisionStampKey(tenantID)
	current, present, err := readMarker(ctx, s.kv, key)
	if err != nil {
		return err
	}
	if present && bytes.Equal(current, fence) {
		return nil
	}
	if heldByCleanup(current) && !heldByCleanup(fence) {
		return &tenant.ProvisionSupersededError{TenantID: tenantID}
	}
	var stamped bool
	if present {
		stamped, err = s.kv.CompareAndSwap(ctx, key, current, fence)
	} else {
		stamped, err = s.kv.PutIfAbsent(ctx, key, fence)
	}
	if err != nil {
		return err
	}
	if !stamped {
		return &tenant.ProvisionSupersededError{TenantID: tenantID}
	}
	return nil
}
