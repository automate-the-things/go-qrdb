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
