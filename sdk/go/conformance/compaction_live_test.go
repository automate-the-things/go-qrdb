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

package conformance

import (
	"errors"
	"maps"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestCompaction_KeepsTheValueLiveAtTheFloorOnEveryTransport: etcd's
// compaction contract, which a client listing at the compaction point or above
// it relies on -- every read at the floor or above it answers as it did before
// the compaction. A key written before the floor and again after it
// still reads its pre-floor value at the floor and at a revision between the
// two; a key deleted at or below the floor and written again is absent at both.
func TestCompaction_KeepsTheValueLiveAtTheFloorOnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCompactionCell(t, tk)
			h := c.as(t, "tenant-a")

			put := func(key, value string) int64 {
				t.Helper()
				if err := h.kv.Put(h.ctx, key, []byte(value)); err != nil {
					t.Fatalf("%s: Put %s: %v", tk, key, err)
				}
				kv, err := h.mvcc.GetRevision(h.ctx, key)
				if err != nil {
					t.Fatalf("%s: GetRevision %s: %v", tk, key, err)
				}
				return kv.ModRevision
			}

			put("r/k", "v1")
			put("r/k", "v2")
			put("r/gone", "g1")
			if err := h.kv.Delete(h.ctx, "r/gone"); err != nil {
				t.Fatalf("%s: Delete gone: %v", tk, err)
			}
			floor := put("r/x", "x1")
			between := put("r/y", "y1") // above the floor, below k's and gone's next writes
			put("r/gone", "g2")
			put("r/k", "v3")

			if err := h.mvcc.Compact(h.ctx, floor); err != nil {
				t.Fatalf("%s: Compact(%d): %v", tk, floor, err)
			}

			for rev, want := range map[int64]map[string]string{
				floor:   {"r/k": "v2", "r/x": "x1"},
				between: {"r/k": "v2", "r/x": "x1", "r/y": "y1"},
			} {
				for key, v := range want {
					kv, err := h.mvcc.GetAtRevision(h.ctx, key, rev)
					if err != nil || string(kv.Value) != v {
						t.Fatalf("%s: GetAtRevision(%s, %d) after compacting to %d = %v, %v; want %s",
							tk, key, rev, floor, kv, err, v)
					}
				}
				if kv, err := h.mvcc.GetAtRevision(h.ctx, "r/gone", rev); err == nil {
					t.Fatalf("%s: gone at %d = %v; it was deleted before the floor", tk, rev, kv)
				}

				resp, err := h.mvcc.Range(h.ctx, []byte("r/"), []byte("r0"), transport.RangeOptions{Revision: rev})
				if err != nil {
					t.Fatalf("%s: Range at %d: %v", tk, rev, err)
				}
				got := map[string]string{}
				for _, kv := range resp.Kvs {
					got[string(kv.Key)] = string(kv.Value)
				}
				if !maps.Equal(got, want) {
					t.Fatalf("%s: Range at %d after compacting to %d = %v, want %v", tk, rev, floor, got, want)
				}
			}
		})
	}
}

// TestCompaction_DeletedKeyAtTheFloorIsNotFoundOnEveryTransport: a key deleted
// before the floor did not exist there, and a point read of it at the floor
// says so -- the SDK's not-found result, not a compaction error, which would
// tell the caller the revision cannot be read -- whether or not the key was
// written again since.
func TestCompaction_DeletedKeyAtTheFloorIsNotFoundOnEveryTransport(t *testing.T) {
	for _, tk := range transportKinds {
		t.Run(string(tk), func(t *testing.T) {
			c := bootCompactionCell(t, tk)
			h := c.as(t, "tenant-a")

			put := func(key string) int64 {
				t.Helper()
				if err := h.kv.Put(h.ctx, key, []byte("v")); err != nil {
					t.Fatalf("%s: Put %s: %v", tk, key, err)
				}
				kv, err := h.mvcc.GetRevision(h.ctx, key)
				if err != nil {
					t.Fatalf("%s: GetRevision %s: %v", tk, key, err)
				}
				return kv.ModRevision
			}

			for _, key := range []string{"d/gone", "d/again"} {
				put(key)
				if err := h.kv.Delete(h.ctx, key); err != nil {
					t.Fatalf("%s: Delete %s: %v", tk, key, err)
				}
			}
			floor := put("d/live")
			put("d/again")
			if err := h.mvcc.Compact(h.ctx, floor); err != nil {
				t.Fatalf("%s: Compact(%d): %v", tk, floor, err)
			}

			for _, key := range []string{"d/gone", "d/again"} {
				kv, err := h.mvcc.GetAtRevision(h.ctx, key, floor)
				var compacted *transport.RevisionCompactedError
				if errors.As(err, &compacted) {
					t.Errorf("%s: GetAtRevision(%s, %d) = %v; a read at the floor is answered", tk, key, floor, err)
				}
				var notFound *transport.KeyNotFoundError
				if !errors.As(err, &notFound) {
					t.Errorf("%s: GetAtRevision(%s, %d) = %v, %T %v; want a *transport.KeyNotFoundError",
						tk, key, floor, kv, err, err)
				}
			}
		})
	}
}
