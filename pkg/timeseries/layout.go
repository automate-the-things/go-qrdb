//go:build qrdb_ts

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

package timeseries

import (
	"encoding/binary"
	"math"
	"sort"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// This file holds the keys of points and of the tag index, and the choice
// between them and the keys of the previous release, which a cluster keeps
// until every member of the group builds these.

// SelectKeys returns s with its keys chosen by compound. With compound true,
// the default of New, every method uses the compound keys. With compound
// false, writes, deletes, retention and reads use the keys and the delete
// rules of the previous release, unless the store they work on has already
// left them. A state machine passes false for a replicated command without
// the compound-keys marker and for every read: the first marked command
// stores the record that the store has left them, so all reads at one applied
// index use the same keys, whatever the node that serves them knows of the
// group's gate.
func SelectKeys(s *Storage, compound bool) *Storage {
	view := *s
	view.previousKeys = !compound
	return &view
}

// usesPreviousKeys reports whether a call on s that reads r works on the
// previous release's keys. A command without the marker that was proposed
// before the first marked one but is ordered after it finds the record, so
// it never adds a point no read would return.
func (s *Storage) usesPreviousKeys(r storage.Reader) (bool, error) {
	if !s.previousKeys {
		return false, nil
	}
	record, err := r.Get([]byte(keyLayoutRecord))
	if err != nil {
		return false, &ReadError{Err: err}
	}
	return record == nil, nil
}

// recordKeyLayout stages the record that the store uses the compound keys.
func recordKeyLayout(batch storage.Batch) error {
	if err := batch.Set([]byte(keyLayoutRecord), []byte{1}); err != nil {
		return &WriteError{Err: err}
	}
	return nil
}

// newPointKey returns the key of a point in the layout previous selects. A
// compound key longer than a key may be is refused with
// *protocol.KeyTooLongError.
func newPointKey(point *DataPoint, previous bool) ([]byte, error) {
	if previous {
		return buildDataPointKey(point.Metric, point.Timestamp, point.Tags), nil
	}
	key := compoundPointKey(point.Metric, point.Timestamp, point.Tags)
	if err := protocol.CheckKeyLen(key); err != nil {
		return nil, err
	}
	return key, nil
}

// compoundPointKey is KeyPrefixPoints followed by the metric as a string
// member, the timestamp as a fixed-width member and every tag, in key order,
// as two string members. It holds the tag set itself, so two tag sets never
// share a key.
func compoundPointKey(metric string, timestamp time.Time, tags map[string]string) []byte {
	names := make([]string, 0, len(tags))
	for name := range tags {
		names = append(names, name)
	}
	sort.Strings(names)

	values := make([][]byte, 0, 2+2*len(names))
	types := make([]index.IndexValueType, 0, 2+2*len(names))
	values = append(values, []byte(metric), timestampMember(timestamp.UnixNano()))
	types = append(types, index.IndexValueTypeString, index.IndexValueTypeFixed64)
	for _, name := range names {
		values = append(values, []byte(name), []byte(tags[name]))
		types = append(types, index.IndexValueTypeString, index.IndexValueTypeString)
	}
	return append([]byte(KeyPrefixPoints), index.EncodeCompoundValue(values, types)...)
}

// metricKeyPrefix is what every compound point key of metric starts with, and
// no compound key of another metric does.
func metricKeyPrefix(metric string) []byte {
	member := index.EncodeCompoundValue(
		[][]byte{[]byte(metric)}, []index.IndexValueType{index.IndexValueTypeString})
	return append([]byte(KeyPrefixPoints), member...)
}

// timestampMember encodes ns so that byte order is time order, times before
// 1970 included.
func timestampMember(ns int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(ns)^(1<<63))
}

// tagIndexKey returns the tag index key of one tag in the layout previous
// selects.
func tagIndexKey(name, value string, previous bool) []byte {
	if previous {
		return []byte(KeyPrefixTagIndex + name + ":" + value)
	}
	members := index.EncodeCompoundValue(
		[][]byte{[]byte(name), []byte(value)},
		[]index.IndexValueType{index.IndexValueTypeString, index.IndexValueTypeString})
	return append([]byte(KeyPrefixTagIndex), members...)
}

// pointRange is a key range that holds the points of one metric between two
// times. Points of other metrics can lie inside it, so what an iterator finds
// there counts only when holds says so.
type pointRange struct {
	lower, upper []byte
	// previous says that the range is one of the previous release's.
	previous bool
}

// iteratorOptions bounds an iterator to the range.
func (r pointRange) iteratorOptions() *storage.IteratorOptions {
	return &storage.IteratorOptions{LowerBound: r.lower, UpperBound: r.upper}
}

// holds reports whether key, met inside the range, is a point of its metric.
func (r pointRange) holds(key []byte) bool {
	if r.previous {
		return isOwnPointKey(key, r.lower)
	}
	return isCompoundPointKey(key, r.lower)
}

// isCompoundPointKey reports whether key, met inside a compound range that
// begins at lower, is a compound key. Points stored before the group began to
// use the compound keys stay under the previous release's keys, and one whose
// metric goes on with zero bytes where this metric ends lies in the range.
//
// The two never look alike. A compound key without tags is as long as lower,
// the metric and a timestamp, and one with tags ends with the zero byte that
// ends a string member. A key of the previous release ends with ":" and the 16
// hexadecimal digits of its tag hash, and none of these can be part of the
// zero bytes that end the metric in lower: such a key is at least nine bytes
// longer than lower and its last byte is not zero.
//
// An empty key is none: an iterator returns one when its store is sealed or
// closed during the copy. It is not valid after that, so the caller's loop ends
// and the caller finds the cause on Error.
func isCompoundPointKey(key, lower []byte) bool {
	return len(key) == len(lower) || (len(key) > 0 && key[len(key)-1] == 0)
}

// closedPointRange covers metric from start to end, both included. A range
// that lies whole before the smallest or after the largest timestamp is empty.
func closedPointRange(metric string, start, end time.Time, previous bool) pointRange {
	if previous {
		return pointRange{
			lower:    buildRangeStartKey(metric, start),
			upper:    buildRangeStartKey(metric, end.Add(time.Nanosecond)),
			previous: true,
		}
	}
	keys := compoundPointRange(metric, clampedUnixNano(start), clampedUnixNano(end))
	if end.Before(time.Unix(0, math.MinInt64)) || start.After(time.Unix(0, math.MaxInt64)) {
		// Both bounds are clamped to the one timestamp nearest to them, which
		// neither reaches.
		keys.upper = keys.lower
	}
	return keys
}

// compoundPointRange covers metric from start to end, both included, in the
// compound keys.
func compoundPointRange(metric string, start, end int64) pointRange {
	prefix := metricKeyPrefix(metric)
	lower := append(prefix[:len(prefix):len(prefix)], timestampMember(start)...)
	if end < math.MaxInt64 {
		return pointRange{lower: lower, upper: append(prefix, timestampMember(end+1)...)}
	}
	// No timestamp follows the largest one, so the range ends where the keys
	// of the metric do: the prefix ends with a zero byte.
	prefix[len(prefix)-1]++
	return pointRange{lower: lower, upper: prefix}
}

// expiredPointRange covers the points of metric before cutoff. A cutoff past
// the last time a point can have covers the point at that time too.
func expiredPointRange(metric string, cutoff time.Time, previous bool) pointRange {
	pastLast := cutoff.After(time.Unix(0, math.MaxInt64))
	if previous {
		if pastLast {
			// The previous keys put the smallest time after the largest.
			cutoff = time.Unix(0, math.MinInt64)
		}
		return pointRange{
			lower:    buildRangeStartKey(metric, time.Unix(0, 0)),
			upper:    buildRangeStartKey(metric, cutoff),
			previous: true,
		}
	}
	if pastLast {
		return compoundPointRange(metric, math.MinInt64, math.MaxInt64)
	}
	prefix := metricKeyPrefix(metric)
	lower := append(prefix[:len(prefix):len(prefix)], timestampMember(math.MinInt64)...)
	return pointRange{lower: lower, upper: append(prefix, timestampMember(clampedUnixNano(cutoff))...)}
}

// clampedUnixNano returns t in nanoseconds, or the nearest timestamp a point
// can have when t lies outside their range.
func clampedUnixNano(t time.Time) int64 {
	switch {
	case t.Before(time.Unix(0, math.MinInt64)):
		return math.MinInt64
	case t.After(time.Unix(0, math.MaxInt64)):
		return math.MaxInt64
	default:
		return t.UnixNano()
	}
}
