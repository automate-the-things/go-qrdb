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

package store_test

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/store"
)

// randomNestedKey returns a byte key built from 1-4 random path segments
// joined by '/'. A small alphabet maximises the chance that two generated
// keys share a '/' prefix relationship with each other -- the shape
// go-qrdb#592 was about.
func randomNestedKey(rng *rand.Rand) []byte {
	segments := rng.Intn(4) + 1
	var b strings.Builder
	alphabet := "abc"
	for i := 0; i < segments; i++ {
		if i > 0 {
			b.WriteByte('/')
		}
		segLen := rng.Intn(3) + 1
		for j := 0; j < segLen; j++ {
			b.WriteByte(alphabet[rng.Intn(len(alphabet))])
		}
	}
	return []byte(b.String())
}

// TestPrefixNestingNeverHaltsApply_PebbleAndMVCC is pkg/store's half of
// go-qrdb#592's property requirement: the pebble and mvcc Raft state
// machines always carry their own PebbleDB storage regardless of
// raft.sm_storage (ResolveTypedWithStorage refuses a non-pebble kind for
// them), so a key and any key for which it is a '/' prefix are just two
// ordinary, independent byte-string keys to PebbleDB -- there is no
// filesystem path derived from either. This pins that property never
// regresses: Update must return nil for every entry, on both state
// machines, over the same random Put/Delete sequences that exercise the
// file-backend collision directly in pkg/storage/file and pkg/statemachine.
func TestPrefixNestingNeverHaltsApply_PebbleAndMVCC(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		open func(t *testing.T) interface {
			Open(ctx context.Context, initialDir string, stopper <-chan struct{}) (uint64, error)
			Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error
		}
	}{
		{"pebble", func(t *testing.T) interface {
			Open(ctx context.Context, initialDir string, stopper <-chan struct{}) (uint64, error)
			Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error
		} {
			return store.NewPebbleStateMachine(nil)
		}},
		{"mvcc", func(t *testing.T) interface {
			Open(ctx context.Context, initialDir string, stopper <-chan struct{}) (uint64, error)
			Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error
		} {
			return store.NewMVCCStateMachine(nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.open(t)
			if _, err := s.Open(ctx, t.TempDir(), nil); err != nil {
				t.Fatalf("Open: %v", err)
			}

			rng := rand.New(rand.NewSource(0xC0FFEE)) // #nosec G404 -- fixed-seed property-test fixture, not a cryptographic use
			for i := 0; i < 300; i++ {
				key := randomNestedKey(rng)
				var cmd []byte
				var err error
				if rng.Intn(4) == 0 {
					cmd, err = kv.EncodeDelete(key)
				} else {
					cmd, err = kv.EncodePut(key, []byte(fmt.Sprintf("v%d", i)))
				}
				if err != nil {
					t.Fatalf("encode entry %d (key=%q): %v", i, key, err)
				}
				results := make([]sm.Result, 1)
				if err := s.Update(ctx, []sm.Entry{{Index: uint64(i + 1), Cmd: cmd}}, results); err != nil {
					t.Fatalf("Update halted Apply at entry %d (key=%q): %v", i, key, err)
				}
			}
		})
	}
}
