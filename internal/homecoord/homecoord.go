// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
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

// Package homecoord carries the barrier coordination and home errors the
// standalone tenant home needs between pkg/seal, pkg/tenant and
// pkg/server/lifecycle, inside the module only: none of them is part of
// the public API of those packages, which the tenant-isolated-by-default
// row does not extend.
package homecoord

import (
	"context"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ErrHomeUnavailable marks a failure of a home store's availability (a home
// whose close has begun) rather than a refusal of the operation itself: the
// same operation can succeed on the home's next open.
var ErrHomeUnavailable = errors.New("tenant: home is unavailable")

// ErrHomeStoreStale is returned by an operation on a home store handed out
// for an earlier incarnation of the tenant: the tenant was removed and
// another registered under its ID, whose home the store never reaches. It
// matches seal.ErrTenantNotFound, the error a public caller tests for.
var ErrHomeStoreStale = fmt.Errorf("%w: the home store was handed out for an earlier incarnation of the tenant", seal.ErrTenantNotFound)

// OnSealingUnlessBegun registers fn on b as b.OnSealing does and reports
// true, unless a seal of b has already taken its observers and not yet
// sealed the barrier: that seal would not call fn, so fn is not registered
// and it reports false. A caller that opens something over b once fn is
// registered thus either has fn called by every seal that has not yet
// sealed b, or learns the seal has begun and opens nothing.
func OnSealingUnlessBegun(b *seal.StorageBarrier, fn func(context.Context) error) bool {
	return sealhook.OnSealingUnlessBegun(b, fn)
}

// SameIncarnation reports whether t and other serve one incarnation of one
// tenant: they are the same barrier, or one replaced the other through
// seal.BarrierRegistry.ReplaceTenantBarrier (an encryption migration) or a
// volume-pool move's reattach. A tenant removed and registered again under
// the same ID is a new incarnation, so a handle bound to the first never
// reaches the second.
func SameIncarnation(t, other *seal.TenantBarrier) bool {
	return sealhook.SameIncarnation(t, other)
}

// SetHomeServices makes source the standalone homes of registry's tenants on
// this node. It lives as long as the registry does: a source whose homes were
// closed keeps refusing, so a tenant's data never goes to another store.
func SetHomeServices(registry *seal.BarrierRegistry, source any) {
	sealhook.SetHomeServices(registry, source)
}

// HomeServices returns the source SetHomeServices set on registry, or nil:
// the node keeps its tenants' homes elsewhere, or has none.
func HomeServices(registry *seal.BarrierRegistry) any {
	return sealhook.HomeServices(registry)
}
