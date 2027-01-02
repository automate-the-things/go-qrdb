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

package store

import (
	"context"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestPebbleStateMachine_EmptyKeyReadRefusedWhenBarrierSealsDuringRead checks
// the record under the zero-length key is read through the lookup's admitted
// reader and its seal check, not the raw database: a barrier that seals
// once the lookup is admitted (its bounded drain expired) refuses the read
// rather than serving the value (Codex round 10 finding 8, #1804).
//
// The record stays in the memtable: Pebble's invariant checks, on under
// -race, panic when a flush writes the zero-length key to an sstable.
func TestPebbleStateMachine_EmptyKeyReadRefusedWhenBarrierSealsDuringRead(t *testing.T) {
	const value = "empty-key-plaintext"
	for _, query := range []interface{}{[]byte{}, ""} {
		t.Run(func() string {
			if _, ok := query.(string); ok {
				return "string"
			}
			return "[]byte"
		}(), func(t *testing.T) {
			var gate quiesce.Gate
			fs := &sealableBarrierFS{FS: vfs.NewMem(), gate: &gate}
			s := NewPebbleStateMachine(&pebble.Options{FS: fs})
			if _, err := s.Open(context.Background(), "sm", nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()
			put, err := kv.EncodePut([]byte{}, []byte(value))
			if err != nil {
				t.Fatalf("EncodePut: %v", err)
			}
			if err := s.Update(context.Background(), []sm.Entry{{Index: 1, Cmd: put}}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("Update: %v", err)
			}
			if got, err := s.Lookup(context.Background(), query); err != nil || !bytesEqual(got, value) {
				t.Fatalf("Lookup before the seal = %v, %v; want %q", got, err, value)
			}

			lookupAdmittedHook = func() { fs.sealed.Store(true) }
			defer func() { lookupAdmittedHook = nil }()
			got, err := s.Lookup(context.Background(), query)
			var sealed *pebbleStorage.SealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("Lookup across the seal = %q, %v; want a *SealedError", got, err)
			}
			if b, ok := got.([]byte); ok && len(b) > 0 {
				t.Fatalf("Lookup across the seal returned %q with its refusal", b)
			}
		})
	}
}

// bytesEqual reports whether a lookup result is the bytes want.
func bytesEqual(got interface{}, want string) bool {
	b, ok := got.([]byte)
	return ok && string(b) == want
}
