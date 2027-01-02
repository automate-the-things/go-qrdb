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
// wrappers of internal/homecoord, never these hooks. Two callers use the
// epoch hooks as they are: pkg/seal/encfs, which cannot import pkg/seal or
// homecoord because the tests of pkg/seal import it, and pkg/server, whose
// home store holds its barrier behind an interface.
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

	// EncryptUntilStored encrypts as (*seal.StorageBarrier).Encrypt does and
	// returns stored besides. The key epoch of the ciphertext is not retired
	// before stored is called, once, when the ciphertext is where a scan of
	// the epochs in use finds it, or when it never will be stored. ok is
	// false, and nothing is encrypted, for any other type of barrier.
	EncryptUntilStored func(barrier any, plaintext []byte) (ciphertext []byte, stored func(), ok bool, err error)

	// BeginRead keeps every key epoch of a *seal.StorageBarrier or
	// *seal.TenantBarrier from being retired until the returned func is
	// called, once. A caller that fetches ciphertext itself calls it before
	// the fetch, and the returned func once the ciphertext is decrypted. For
	// any other type of barrier it does nothing.
	BeginRead func(barrier any) (end func())

	// SetHomeServices makes source the standalone tenant-home services of a
	// *seal.BarrierRegistry, and HomeServices returns it, nil when none is
	// set.
	SetHomeServices func(registry, source any)
	HomeServices    func(registry any) any
)
