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

// Package sealhook holds the barrier coordination pkg/seal lends to the
// rest of the module and to no one else. pkg/seal sets these hooks in its
// init; it imports this package, so this package imports nothing of
// pkg/seal and the hooks take its types as any. Callers use the typed
// wrappers of internal/homecoord, never these hooks.
package sealhook

import "context"

var (
	// OnSealingUnlessBegun registers fn on a *seal.StorageBarrier as
	// OnSealing does and reports true, unless a seal of the barrier has
	// already taken its observers and not yet sealed it.
	OnSealingUnlessBegun func(barrier any, fn func(context.Context) error) bool

	// SameIncarnation reports whether two *seal.TenantBarrier serve one
	// incarnation of one tenant.
	SameIncarnation func(t, other any) bool

	// SetHomeServices makes source the standalone tenant-home services of a
	// *seal.BarrierRegistry, and HomeServices returns it, nil when none is
	// set.
	SetHomeServices func(registry, source any)
	HomeServices    func(registry any) any
)
