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

package database

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// TestBarrierBackend_AtomicRefusalIsTheCanonicalMarker: a barrier backend over
// an inner backend with no atomic primitives refuses every guarded write with
// kvstore.ErrAtomicWriteUnsupported — the stack's ONE marker for "this store
// cannot write atomically" — so a caller tests one error however many layers
// the refusal crossed.
func TestBarrierBackend_AtomicRefusalIsTheCanonicalMarker(t *testing.T) {
	ctx := context.Background()
	b := NewBarrierBackend(NewRemoteBackend(nil), &xorBarrier{mask: 0x5A})
	if _, ok := any(NewRemoteBackend(nil)).(AtomicBackend); ok {
		t.Fatal("precondition: RemoteBackend must not offer atomic writes")
	}

	calls := map[string]func() (bool, error){
		"PutIfAbsent":      func() (bool, error) { return b.PutIfAbsent(ctx, []byte("k"), []byte("v")) },
		"CompareAndSwap":   func() (bool, error) { return b.CompareAndSwap(ctx, []byte("k"), []byte("a"), []byte("b")) },
		"CompareAndDelete": func() (bool, error) { return b.CompareAndDelete(ctx, []byte("k"), []byte("a")) },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			ok, err := call()
			if ok {
				t.Fatal("a refused guarded write reported success")
			}
			if !errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
				t.Fatalf("err = %v, want it to match kvstore.ErrAtomicWriteUnsupported", err)
			}
		})
	}
}
