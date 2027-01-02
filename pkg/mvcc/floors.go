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

package mvcc

import (
	"bytes"
	"maps"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// compactionFloors is an immutable snapshot of the store's compaction floors:
// for each keyspace prefix that has been compacted, the revision it was
// compacted to, the floor of the node keyspace, and the floor of each single
// key whose history was erased.
//
// The store keeps a floor per prefix rather than one for the whole store
// because one store serves many databases -- every prefix-isolated tenant's
// databases share the system shard -- and compacting one database must not
// discard another's history. A read is refused when its revision is
// below a floor that covers it: for a key, the floor of every prefix of the
// key; for a range, every floor whose keyspace the range overlaps. A read at
// such a floor is answered, because a compaction keeps each key's state there.
// An erased key's own floor is different: nothing of the key is kept at it, so
// a read at it is refused too (readableKey, readableRange).
//
// The node keyspace is every key outside all "<tenant>/<db>/" namespaces
// (tenantid.NamespaceOf): the node's own internal records and the system
// tenant's raw keyspace. Its floor covers exactly those keys, so it never
// covers a key of any tenant's database.
//
// A snapshot is never modified after it is published; with returns a new one.
// Readers load the current snapshot through an atomic pointer, so a read never
// takes a lock and never observes a half-applied compaction.
type compactionFloors struct {
	// byPrefix maps a compacted prefix to its floor.
	byPrefix map[string]int64

	// lengths holds the distinct lengths of the prefixes in byPrefix,
	// ascending, so a key's covering floors are found with one map lookup per
	// length rather than a scan of every floor.
	lengths []int

	// node is the node keyspace's floor; zero when it was never compacted.
	node int64

	// byKey maps a single key whose history was erased to its floor, the
	// newest revision of which nothing is kept. It covers that key alone,
	// never a longer key that begins with it.
	byKey map[string]int64
}

// emptyFloors is the snapshot of a store nothing has been compacted in.
var emptyFloors = &compactionFloors{byPrefix: map[string]int64{}}

// with returns a copy of f with prefix's floor set to revision.
func (f *compactionFloors) with(prefix []byte, revision int64) *compactionFloors {
	next := &compactionFloors{byPrefix: make(map[string]int64, len(f.byPrefix)+1), node: f.node, byKey: f.byKey}
	for p, rev := range f.byPrefix {
		next.byPrefix[p] = rev
	}
	next.byPrefix[string(prefix)] = revision
	for p := range next.byPrefix {
		if !slices.Contains(next.lengths, len(p)) {
			next.lengths = append(next.lengths, len(p))
		}
	}
	slices.Sort(next.lengths)
	return next
}

// withNode returns a copy of f with the node keyspace's floor set to
// revision.
func (f *compactionFloors) withNode(revision int64) *compactionFloors {
	next := *f
	next.node = revision
	return &next
}

// withKey returns a copy of f with the floor of the single key key set to
// revision.
func (f *compactionFloors) withKey(key []byte, revision int64) *compactionFloors {
	next := *f
	next.byKey = make(map[string]int64, len(f.byKey)+1)
	maps.Copy(next.byKey, f.byKey)
	next.byKey[string(key)] = revision
	return &next
}

// forKey returns the highest floor covering key: the key's own floor, the
// largest floor among the prefixes of key, including the empty prefix, and the
// node keyspace's floor when key lies outside every database namespace. Zero
// means nothing covering key has been compacted.
func (f *compactionFloors) forKey(key []byte) int64 {
	return f.coveringKey(key, 0)
}

// readableKey returns the lowest revision key can be read at, zero when every
// revision can: the highest floor covering it, or the revision after the key's
// own floor when its history was erased.
func (f *compactionFloors) readableKey(key []byte) int64 {
	return f.coveringKey(key, 1)
}

// coveringKey is the highest floor covering key, with erased added to the
// key's own floor.
func (f *compactionFloors) coveringKey(key []byte, erased int64) int64 {
	var floor int64
	if rev, ok := f.byKey[string(key)]; ok {
		floor = rev + erased
	}
	for _, n := range f.lengths {
		if n > len(key) {
			break
		}
		if rev, ok := f.byPrefix[string(key[:n])]; ok && rev > floor {
			floor = rev
		}
	}
	if f.node > floor {
		if _, namespaced := tenantid.NamespaceOf(key); !namespaced {
			floor = f.node
		}
	}
	return floor
}

// forRange returns the highest floor whose keyspace overlaps [start, end). A
// nil end is unbounded above. The node keyspace's floor counts unless the
// whole range lies inside one database namespace -- the only ranges that
// provably hold no node-keyspace key.
func (f *compactionFloors) forRange(start, end []byte) int64 {
	return f.coveringRange(start, end, 0)
}

// readableRange returns the lowest revision [start, end) can be read at, zero
// when every revision can. An erased key in the range counts as in readableKey.
func (f *compactionFloors) readableRange(start, end []byte) int64 {
	return f.coveringRange(start, end, 1)
}

// coveringRange is the highest floor whose keyspace overlaps [start, end),
// with erased added to the floor of each single key.
func (f *compactionFloors) coveringRange(start, end []byte, erased int64) int64 {
	var floor int64
	for p, rev := range f.byPrefix {
		if rev > floor && prefixOverlaps([]byte(p), start, end) {
			floor = rev
		}
	}
	for k, rev := range f.byKey {
		if rev+erased > floor && k >= string(start) && (end == nil || k < string(end)) {
			floor = rev + erased
		}
	}
	if f.node > floor && !withinOneNamespace(start, end) {
		floor = f.node
	}
	return floor
}

// withinOneNamespace reports whether every key in [start, end) lies under the
// database namespace of start.
func withinOneNamespace(start, end []byte) bool {
	ns, ok := tenantid.NamespaceOf(start)
	if !ok || end == nil {
		return false
	}
	nsEnd := prefixEnd(ns)
	return nsEnd != nil && bytes.Compare(end, nsEnd) <= 0
}

// prefixOverlaps reports whether the keyspace of prefix -- every key that
// begins with it -- intersects [start, end). A nil end is unbounded above.
func prefixOverlaps(prefix, start, end []byte) bool {
	if pEnd := prefixEnd(prefix); pEnd != nil && bytes.Compare(start, pEnd) >= 0 {
		return false
	}
	if end != nil && bytes.Compare(prefix, end) >= 0 {
		return false
	}
	return true
}
