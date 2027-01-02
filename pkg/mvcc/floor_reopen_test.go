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

package mvcc

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// compactAsAlpha leaves in st what v0.10.0-alpha's compaction to revision left
// of the keys beginning with prefix: each key's newest entry whatever its
// revision, every other entry at or below revision gone, no change-log entry
// at or below revision, and revision recorded at floorKey.
func compactAsAlpha(t *testing.T, st storage.Storage, prefix string, floorKey []byte, revision int64) {
	t.Helper()
	iter := st.NewIterator(&storage.IteratorOptions{LowerBound: []byte{prefixData}, UpperBound: []byte{prefixData + 1}})
	defer func() { _ = iter.Close() }()
	batch := st.Batch()
	defer func() { _ = batch.Close() }()

	newest := map[string]bool{} // the keys whose newest entry was visited
	if err := forEachDataKeyWithPrefix(iter, []byte(prefix), func(raw, _ []byte) error {
		key, rev, err := DecodeDataKey(raw)
		if err != nil {
			return err
		}
		superseded := newest[string(key)]
		newest[string(key)] = true
		if rev > revision {
			return nil
		}
		if err := batch.Delete(EncodeRevIndexKey(rev, key)); err != nil {
			return err
		}
		if !superseded {
			return nil
		}
		return batch.Delete(append([]byte(nil), raw...))
	}); err != nil {
		t.Fatalf("visit the entries: %v", err)
	}
	if err := batch.Set(floorKey, EncodeRevision(revision)); err != nil {
		t.Fatalf("set the floor: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestReopen_ReadAtAFloorThatDidNotKeepTheState: a floor v0.10.0-alpha's
// compaction recorded says nothing of the state at it. Reopened by this
// release, a read at that floor is refused, as a read below it is, for a key
// whose state there is not held, and a range that covers such a key is refused
// in every form rather than answered without the key. What is held is
// answered. Both floors a compaction records, a prefix's and the node
// keyspace's.
func TestReopen_ReadAtAFloorThatDidNotKeepTheState(t *testing.T) {
	put := func(key, value string) func(*Store) error {
		return func(s *Store) error { _, err := s.Put([]byte(key), []byte(value), 0); return err }
	}
	del := func(key string) func(*Store) error {
		return func(s *Store) error { _, err := s.Delete([]byte(key)); return err }
	}
	floors := map[string]struct {
		prefix  string
		key     []byte
		compact func(*Store, int64) error
	}{
		"prefix": {"acme/app/", CompactionFloorKey([]byte("acme/app/")), func(s *Store, rev int64) error { return s.CompactPrefix([]byte("acme/app/"), rev) }},
		"node":   {"node-", NodeCompactionFloorKey(), func(s *Store, rev int64) error { return s.CompactNodeKeyspace(rev) }},
	}
	const k, other = "k", "other"
	cases := map[string]struct {
		// writes are made at revisions 1, 2, ...; the alpha compaction to
		// alpha follows them, when it is set, then this release's to current.
		writes         func(prefix string) []func(*Store) error
		alpha, current int64
		at             int64
		refused        bool
		want           map[string]string // what is held at the revision
	}{
		"updated after the floor": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), put(p+k, "v3")}
			},
			alpha: 2, at: 2, refused: true, want: map[string]string{other: "o"},
		},
		"deleted after the floor": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), del(p + k)}
			},
			alpha: 2, at: 2, refused: true, want: map[string]string{other: "o"},
		},
		"deleted and written again after the floor": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), del(p + k), put(p+k, "v4")}
			},
			alpha: 2, at: 2, refused: true, want: map[string]string{other: "o"},
		},
		"created after the floor": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+other, "o1"), put(p+other, "o"), put(p+k, "v3"), put(p+k, "v4")}
			},
			alpha: 2, at: 2, want: map[string]string{other: "o"},
		},
		"unchanged since the floor": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), put(p+"later", "l")}
			},
			alpha: 2, at: 2, want: map[string]string{k: "v1", other: "o"},
		},
		"the floor of this release": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), put(p+k, "v3")}
			},
			current: 2, at: 2, want: map[string]string{k: "v1", other: "o"},
		},
		"this release's floor above it, state not held": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), put(p+other, "o3"), put(p+k, "v4")}
			},
			alpha: 2, current: 3, at: 3, refused: true, want: map[string]string{other: "o3"},
		},
		"this release's floor above it, state held": {
			writes: func(p string) []func(*Store) error {
				return []func(*Store) error{put(p+k, "v1"), put(p+other, "o"), put(p+k, "v3"), put(p+k, "v4")}
			},
			alpha: 2, current: 3, at: 3, want: map[string]string{k: "v3", other: "o"},
		},
	}
	for floorName, floor := range floors {
		for name, c := range cases {
			t.Run(floorName+"/"+name, func(t *testing.T) {
				st := memory.NewStorage()
				t.Cleanup(func() { _ = st.Close() })
				written, err := New(st)
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				for i, write := range c.writes(floor.prefix) {
					if err := write(written); err != nil {
						t.Fatalf("write %d: %v", i+1, err)
					}
				}
				if c.alpha > 0 {
					compactAsAlpha(t, st, floor.prefix, floor.key, c.alpha)
				}
				if c.current > 0 {
					reopened, err := New(st)
					if err != nil {
						t.Fatalf("reopen to compact: %v", err)
					}
					if err := floor.compact(reopened, c.current); err != nil {
						t.Fatalf("compact to %d: %v", c.current, err)
					}
				}

				s, err := New(st)
				if err != nil {
					t.Fatalf("reopen: %v", err)
				}
				start, end := []byte(floor.prefix), prefixEnd([]byte(floor.prefix))
				if !c.refused {
					if got := rangeAt(t, s, floor.prefix, c.at); !sameReads(got, c.want) {
						t.Fatalf("Range at %d = %v, want %v", c.at, got, c.want)
					}
					if got := readsAt(t, s, floor.prefix, c.at); got[k] != c.want[k] || got[other] != c.want[other] {
						t.Fatalf("GetAtRevision at %d = %v, want %v", c.at, got, c.want)
					}
					return
				}

				key := []byte(floor.prefix + k)
				_, err = s.GetAtRevision(key, c.at)
				requireCompactedAt(t, err, c.at)
				for form, r := range rangeForms {
					opts := append([]service.RangeOption{service.WithRevision(c.at)}, r.opts...)
					for _, bounds := range [][2][]byte{{start, end}, {key, nil}} {
						kvs, count, _, err := s.Range(bounds[0], bounds[1], opts...)
						requireCompactedAt(t, err, c.at)
						if kvs != nil || count != 0 {
							t.Fatalf("a refused %s read answered %v, count %d", form, kvs, count)
						}
					}
				}
				// The current state is read as before.
				if _, _, _, err := s.Range(start, end); err != nil {
					t.Fatalf("Range of the current state: %v", err)
				}
				// A key whose state is held is answered at the same floor.
				if kv, err := s.GetAtRevision([]byte(floor.prefix+other), c.at); err != nil || string(kv.Value) != c.want[other] {
					t.Fatalf("GetAtRevision(%s) at %d = %v, %v; want %q", other, c.at, kv, err, c.want[other])
				}
			})
		}
	}
}
