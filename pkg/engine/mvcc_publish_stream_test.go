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

package engine

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// shrinkMovePages sets the prefix move's page bound for one test.
func shrinkMovePages(t *testing.T, keys int) {
	t.Helper()
	old := movePrefixPageKeys
	movePrefixPageKeys = keys
	t.Cleanup(func() { movePrefixPageKeys = old })
}

// pageValue is a non-JSON value of n bytes unique to i, as a sqlite page is.
func pageValue(i, n int) string {
	return string(bytes.Repeat([]byte{0xA5, byte(i)}, n/2))
}

// TestMVCCEngine_MovePrefix_StreamsTheSource publishes a source many times
// the move's page bound through the real apply path and shows the move is
// the one it always was (every key at the destination with its value, at one
// revision, the source gone) while the engine's own counter of source bytes
// held at once stays within one page and one record (#926 round 42, #10).
// Keys of several lengths cross the meta scan's per-length runs.
func TestMVCCEngine_MovePrefix_StreamsTheSource(t *testing.T) {
	const (
		pageKeys = 8
		keys     = 200
		valueLen = 512
		src      = "db/s/1/"
		dst      = "db/p/"
	)
	for _, withUnique := range []bool{false, true} {
		t.Run(fmt.Sprintf("unique index %v", withUnique), func(t *testing.T) {
			shrinkMovePages(t, pageKeys)
			eng := newScopedEngine(t)
			idx := uint64(1)
			if withUnique {
				// A unique index elsewhere makes the move read each value
				// for the pre-check; none of these keys is in its scope.
				applyOne(t, eng, idx, mustEncode(protocol.EncodeIndexCreateOpts("tenant-a/sales/users.email", "email",
					protocol.IndexCreateOptions{Unique: true})))
				idx++
			}
			var sourceBytes, maxKey int
			for i := range keys {
				k := fmt.Sprintf("%s%d", src, i)
				applyMVCCPut(t, eng, idx, k, pageValue(i, valueLen))
				idx++
				sourceBytes += len(k) + valueLen
				maxKey = max(maxKey, len(k))
			}
			// An existing destination key is overwritten by the move.
			applyMVCCPut(t, eng, idx, dst+"7", "old")
			idx++
			before := eng.Store().CurrentRevision()

			res := applyOne(t, eng, idx, movePrefixEntry(t, idx, src, dst, keys, nil).Cmd)
			if _, refused := protocol.DecodeAppError(res.Data); refused {
				t.Fatalf("move refused: %s", res.Data)
			}
			rev := before + 1
			if got := eng.Store().CurrentRevision(); got != rev || res.Value != uint64(rev) {
				t.Fatalf("revision = %d, result %d, want %d: a move is one revision", got, res.Value, rev)
			}
			for i := range keys {
				if mvccLive(t, eng, fmt.Sprintf("%s%d", src, i)) {
					t.Fatalf("source key %d survived the move", i)
				}
				v, mod := mvccValue(t, eng, fmt.Sprintf("%s%d", dst, i))
				if v != pageValue(i, valueLen) || mod != rev {
					t.Fatalf("destination key %d = %d bytes at %d, want its source value at %d", i, len(v), mod, rev)
				}
			}

			// One page of source keys, or one record and its destination's
			// prior value under validation: never the source.
			bound := int64(pageKeys*maxKey + 2*maxKey + 2*valueLen)
			peak := eng.movePeakBufferedBytes
			if peak <= 0 || peak > bound {
				t.Fatalf("peak buffered bytes = %d, want within (0, %d]", peak, bound)
			}
			if peak*20 > int64(sourceBytes) {
				t.Fatalf("peak buffered bytes = %d for a %d-byte source: the move holds the source", peak, sourceBytes)
			}
		})
	}
}

// TestMVCCEngine_MovePrefix_StreamedUniqueCheckSpansPages moves JSON
// records from outside a unique index's scope into it across many pages:
// two records carrying one value pages apart refuse the whole move, and
// distinct values move and are indexed.
func TestMVCCEngine_MovePrefix_StreamedUniqueCheckSpansPages(t *testing.T) {
	const (
		idxName = "tenant-a/sales/users.email"
		src     = "tenant-a/stage/1/"
		dst     = "tenant-a/sales/records/"
		records = 40
	)
	setup := func(t *testing.T, email func(i int) string) (*MVCCEngine, uint64) {
		t.Helper()
		shrinkMovePages(t, 4)
		eng := newScopedEngine(t)
		applyOne(t, eng, 1, mustEncode(protocol.EncodeIndexCreateOpts(idxName, "email", protocol.IndexCreateOptions{Unique: true})))
		for i := range records {
			applyMVCCPut(t, eng, uint64(2+i), fmt.Sprintf("%s%02d", src, i), fmt.Sprintf(`{"email":%q}`, email(i)))
		}
		return eng, uint64(2 + records)
	}

	t.Run("duplicate pages apart refuses", func(t *testing.T) {
		eng, idx := setup(t, func(i int) string {
			if i == 37 {
				return "u3@x"
			}
			return fmt.Sprintf("u%d@x", i)
		})
		before := eng.Store().CurrentRevision()
		res := applyOne(t, eng, idx, movePrefixEntry(t, idx, src, dst, records, nil).Cmd)
		if _, refused := protocol.DecodeAppError(res.Data); !refused {
			t.Fatalf("a move claiming one unique value twice was not refused: %+v", res)
		}
		if got := eng.Store().CurrentRevision(); got != before {
			t.Fatalf("revision = %d, want %d: a refused move writes nothing", got, before)
		}
		for i := range records {
			if !mvccLive(t, eng, fmt.Sprintf("%s%02d", src, i)) || mvccLive(t, eng, fmt.Sprintf("%s%02d", dst, i)) {
				t.Fatalf("a refused move changed record %d", i)
			}
		}
	})

	t.Run("distinct values move", func(t *testing.T) {
		eng, idx := setup(t, func(i int) string { return fmt.Sprintf("u%d@x", i) })
		res := applyOne(t, eng, idx, movePrefixEntry(t, idx, src, dst, records, nil).Cmd)
		if _, refused := protocol.DecodeAppError(res.Data); refused {
			t.Fatalf("move refused: %s", res.Data)
		}
		moved := make([]string, 0, records)
		for i := range records {
			if mvccLive(t, eng, fmt.Sprintf("%s%02d", src, i)) {
				t.Fatalf("record %d survived the move", i)
			}
			moved = append(moved, fmt.Sprintf("%s%02d", dst, i))
		}
		assertIndexed(t, eng, idxName, moved...)
	})
}
