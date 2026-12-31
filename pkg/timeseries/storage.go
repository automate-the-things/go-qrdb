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

// Package timeseries provides time-series data storage and aggregation over
// the storage.Storage abstraction. Data points are stored using composite
// keys that enable efficient time-range queries. Every write stages into a
// caller-supplied storage.Batch rather than committing one of its own, so a
// time-series write is atomic with whatever else the caller's apply batch
// contains; every read goes through the storage.Reader half of the same
// storage.Storage, which is what makes this package work identically over
// memory, file, pebble or objstore.
package timeseries

import (
	"encoding/binary"
	"hash/fnv"
	"math"
	"sort"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Storage provides time-series data storage and aggregation over a
// storage.Storage. All methods are safe for concurrent use.
type Storage struct {
	stg storage.Storage
	// reader serves every query: stg itself, or the snapshot a View binds.
	reader storage.Reader
	// closed is shared with every View of this Storage.
	closed *atomic.Bool
	// previousKeys asks for the previous release's keys (SelectKeys).
	previousKeys bool
}

// New creates a new time-series Storage over the given storage.Storage. The
// Storage does not own stg: the caller opens and closes it, exactly as the
// caller owns the storage.Batch passed to every write method.
func New(stg storage.Storage) (*Storage, error) {
	if stg == nil {
		return nil, &NilDBError{}
	}
	return &Storage{stg: stg, reader: stg, closed: new(atomic.Bool)}, nil
}

// View returns s with every query read through r rather than through live
// storage. A caller binds r to a published snapshot so a time-series answer
// and a KV read through the same reader come from one commit; writes still
// go to the batch each write method is given. The view shares s's closed
// state.
func (s *Storage) View(r storage.Reader) *Storage {
	return &Storage{stg: s.stg, reader: r, closed: s.closed, previousKeys: s.previousKeys}
}

// Write stages a single data point into batch.
func (s *Storage) Write(batch storage.Batch, metric string, value float64, timestamp time.Time, tags map[string]string) error {
	if s.closed.Load() {
		return &ClosedError{}
	}
	if metric == "" {
		return &InvalidMetricError{}
	}
	if timestamp.IsZero() {
		return &InvalidTimestampError{}
	}
	return s.writePointInBatch(batch, &DataPoint{
		Metric:    metric,
		Value:     value,
		Timestamp: timestamp,
		Tags:      tags,
	})
}

// WritePoint stages a single validated DataPoint into batch.
func (s *Storage) WritePoint(batch storage.Batch, point *DataPoint) error {
	if s.closed.Load() {
		return &ClosedError{}
	}
	if err := point.Validate(); err != nil {
		return err
	}
	return s.writePointInBatch(batch, point)
}

// writePointInBatch stages a point's record and its metric/tag index entries
// into batch. The caller has already validated point. A key that is too long
// is refused before anything is staged.
func (s *Storage) writePointInBatch(batch storage.Batch, point *DataPoint) error {
	previous, err := s.usesPreviousKeys(batch)
	if err != nil {
		return err
	}
	key, err := newPointKey(point, previous)
	if err != nil {
		return err
	}
	encoded, err := encodeDataPoint(point)
	if err != nil {
		return err
	}
	if !previous {
		if err := recordKeyLayout(batch); err != nil {
			return err
		}
	}
	if err := batch.Set(key, encoded); err != nil {
		return &WriteError{Err: err}
	}
	if err := s.updateMetricIndexInBatch(batch, point.Metric); err != nil {
		return err
	}
	return s.updateTagIndexesInBatch(batch, point.Tags, previous)
}

// WriteBatch stages multiple data points into batch, along with the metric
// and tag index entries their metrics and tags require. One point whose key is
// too long refuses the whole batch before anything is staged.
func (s *Storage) WriteBatch(batch storage.Batch, points []DataPoint) error {
	if s.closed.Load() {
		return &ClosedError{}
	}

	for i := range points {
		if points[i].Metric == "" {
			return &InvalidMetricError{}
		}
		if points[i].Timestamp.IsZero() {
			return &InvalidTimestampError{}
		}
	}

	if len(points) == 0 {
		return nil
	}

	previous, err := s.usesPreviousKeys(batch)
	if err != nil {
		return err
	}
	keys := make([][]byte, len(points))
	for i := range points {
		key, err := newPointKey(&points[i], previous)
		if err != nil {
			return err
		}
		keys[i] = key
	}
	if !previous {
		if err := recordKeyLayout(batch); err != nil {
			return err
		}
	}

	uniqueMetrics := make(map[string]bool)
	uniqueTags := make(map[string]bool)

	for i := range points {
		encoded, err := encodeDataPoint(&points[i])
		if err != nil {
			return err
		}
		if err := batch.Set(keys[i], encoded); err != nil {
			return &WriteError{Err: err}
		}

		uniqueMetrics[points[i].Metric] = true
		for k, v := range points[i].Tags {
			uniqueTags[string(tagIndexKey(k, v, previous))] = true
		}
	}

	for metric := range uniqueMetrics {
		idxKey := []byte(KeyPrefixMetricIndex + metric)
		if err := batch.Set(idxKey, []byte{1}); err != nil {
			return &WriteError{Err: err}
		}
	}

	for idxKey := range uniqueTags {
		if err := batch.Set([]byte(idxKey), []byte{1}); err != nil {
			return &WriteError{Err: err}
		}
	}

	return nil
}

// Query retrieves data points for a metric within the given time range.
// Optional TSQueryOption values configure tag filtering, limits, and ordering.
// Reads go through the Storage's own storage.Reader: a query is never part of
// an in-flight apply batch, so it always sees committed state.
func (s *Storage) Query(metric string, start, end time.Time, opts ...TSQueryOption) ([]DataPoint, error) {
	if s.closed.Load() {
		return nil, &ClosedError{}
	}
	if metric == "" {
		return nil, &InvalidMetricError{}
	}
	if start.IsZero() || end.IsZero() {
		return nil, &InvalidTimestampError{}
	}
	if end.Before(start) {
		return nil, &InvalidTimeRangeError{Start: start, End: end}
	}

	qo := ApplyTSQueryOptions(opts)

	previous, err := s.usesPreviousKeys(s.reader)
	if err != nil {
		return nil, err
	}
	keys := closedPointRange(metric, start, end, previous)

	iter := s.reader.NewIterator(keys.iteratorOptions())
	defer func() { _ = iter.Close() }()

	var results []DataPoint

	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if !keys.holds(iter.Key()) {
			continue
		}
		// A seal during the copy leaves Value nil with the seal on Error:
		// that is a retryable read failure, not a corrupt point.
		raw := iter.Value()
		if err := iter.Error(); err != nil {
			return nil, &ReadError{Err: err}
		}
		dp, err := decodeDataPoint(raw)
		if err != nil {
			return nil, err
		}

		if qo.Tags != nil && !matchesTags(dp.Tags, qo.Tags) {
			continue
		}

		results = append(results, *dp)

		if qo.Limit > 0 && len(results) >= qo.Limit && !qo.Descending {
			break
		}
	}

	if err := iter.Error(); err != nil {
		return nil, &ReadError{Err: err}
	}

	if qo.Descending {
		reverseDataPoints(results)
		if qo.Limit > 0 && len(results) > qo.Limit {
			results = results[:qo.Limit]
		}
	}

	if results == nil {
		results = []DataPoint{}
	}
	return results, nil
}

// QueryRich performs a rich query with aggregation, downsampling, and groupBy
// support. It returns a QueryResult containing raw or aggregated data.
func (s *Storage) QueryRich(req *QueryRequest) (*QueryResult, error) {
	if s.closed.Load() {
		return nil, &ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return nil, err
	}

	previous, err := s.usesPreviousKeys(s.reader)
	if err != nil {
		return nil, err
	}
	keys := closedPointRange(req.Metric, req.StartTime, req.EndTime, previous)

	iter := s.reader.NewIterator(keys.iteratorOptions())
	defer func() { _ = iter.Close() }()

	points := make([]*DataPoint, 0)
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if !keys.holds(iter.Key()) {
			continue
		}
		// A seal during the copy leaves Value nil with the seal on Error:
		// that is a retryable read failure, not a corrupt point.
		raw := iter.Value()
		if err := iter.Error(); err != nil {
			return nil, &ReadError{Err: err}
		}
		dp, err := decodeDataPoint(raw)
		if err != nil {
			return nil, err
		}
		if req.Tags != nil && !matchesTags(dp.Tags, req.Tags) {
			continue
		}
		points = append(points, dp)
		if req.Limit > 0 && len(points) >= req.Limit && req.Aggregation == AggNone {
			break
		}
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Err: err}
	}

	result := &QueryResult{
		Metric: req.Metric,
		Tags:   req.Tags,
		Points: points,
	}

	if req.Aggregation != AggNone {
		switch {
		case len(req.GroupBy) > 0:
			result.GroupedResults = groupAndAggregate(points, req.GroupBy, req.Aggregation, req.Interval, req.Percentile)
		case req.Interval > 0:
			result.Points = downsample(points, req.Interval, req.Aggregation, req.Percentile)
		default:
			value := aggregatePoints(points, req.Aggregation, req.Percentile)
			result.AggregatedValue = &value
		}
	}

	return result, nil
}

// DeleteSeries stages the deletion of data points matching req into batch.
// The matching scan reads through batch itself (not the Storage's own
// storage.Reader), so a delete sees points an earlier entry of the same apply
// batch already wrote.
//
// A request with no start time begins at the smallest timestamp a point key
// can hold and one with no end time ends at the largest, never at a time taken
// from the clock: the same request over the same points deletes the same set
// wherever and whenever it is applied.
//
// A request that came without the compound-keys marker and finds the compound
// keys in use begins at 1970 when it has no start time, as it did where it
// was proposed.
//
// On the previous release's keys (SelectKeys) the delete keeps that release's
// rules, so that every member of a group agrees: the default start is 1970,
// the default end is one hundred years after the applying node's clock, and
// every point in the key range is deleted whatever its metric.
func (s *Storage) DeleteSeries(batch storage.Batch, req *DeleteRequest) error {
	if s.closed.Load() {
		return &ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return err
	}

	previous, err := s.usesPreviousKeys(batch)
	if err != nil {
		return err
	}
	startTime, endTime := req.StartTime, req.EndTime
	if startTime.IsZero() {
		startTime = time.Unix(0, math.MinInt64)
		if s.previousKeys {
			startTime = time.Unix(0, 0)
		}
	}
	if endTime.IsZero() {
		endTime = time.Unix(0, math.MaxInt64)
		if previous {
			endTime = time.Now().Add(100 * 365 * 24 * time.Hour)
		}
	}
	if !previous {
		if err := recordKeyLayout(batch); err != nil {
			return err
		}
	}

	keys := closedPointRange(req.Metric, startTime, endTime, previous)
	iter := batch.NewIterator(keys.iteratorOptions())
	defer func() { _ = iter.Close() }()

	var toDelete [][]byte
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := iter.Key()
		if !previous && !keys.holds(key) {
			continue
		}
		if len(req.Tags) > 0 {
			raw := iter.Value()
			if err := iter.Error(); err != nil {
				return &ReadError{Err: err}
			}
			dp, err := decodeDataPoint(raw)
			if err != nil {
				return err
			}
			if !matchesTags(dp.Tags, req.Tags) {
				continue
			}
		}
		toDelete = append(toDelete, cloneKey(key))
	}
	if err := iter.Error(); err != nil {
		return &ReadError{Err: err}
	}

	for _, key := range toDelete {
		if err := batch.Delete(key); err != nil {
			return &WriteError{Err: err}
		}
	}

	// A delete of every point of the metric removes its index entry too. On
	// the previous keys that is one without bounds.
	everyPoint := req.StartTime.IsZero() && req.EndTime.IsZero()
	if !previous {
		everyPoint = clampedUnixNano(startTime) == math.MinInt64 && clampedUnixNano(endTime) == math.MaxInt64
	}
	if len(req.Tags) == 0 && everyPoint {
		metricKey := []byte(KeyPrefixMetricIndex + req.Metric)
		if err := batch.Delete(metricKey); err != nil {
			return &WriteError{Err: err}
		}
	}

	return nil
}

// GetRetentionPolicy retrieves the retention policy for the given metric.
// Returns a default (zero-value) policy if none has been set.
func (s *Storage) GetRetentionPolicy(metric string) (*RetentionPolicy, error) {
	if s.closed.Load() {
		return nil, &ClosedError{}
	}

	data, err := s.reader.Get([]byte(KeyPrefixRetention + metric))
	if err != nil {
		return nil, &ReadError{Err: err}
	}
	if data == nil {
		return &RetentionPolicy{}, nil
	}

	policy, err := decodeRetentionPolicy(data)
	if err != nil {
		return nil, &DecodeError{Reason: "retention policy: " + err.Error()}
	}
	return policy, nil
}

// SetRetentionPolicy stages the retention policy for the given metric into batch.
func (s *Storage) SetRetentionPolicy(batch storage.Batch, metric string, policy *RetentionPolicy) error {
	if s.closed.Load() {
		return &ClosedError{}
	}
	if policy == nil {
		return &NilRetentionPolicyError{}
	}
	key := []byte(KeyPrefixRetention + metric)
	data, err := encodeRetentionPolicy(policy)
	if err != nil {
		return &WriteError{Err: err}
	}
	if err := batch.Set(key, data); err != nil {
		return &WriteError{Err: err}
	}
	return nil
}

// MaxRetentionDeletesPerApply bounds how many expired points a single
// ApplyRetention call deletes. A metric with a backlog larger than the
// bound is swept across several ApplyRetention commands (subsequent
// retention-scheduler ticks) rather than in one unbounded Raft entry.
const MaxRetentionDeletesPerApply = 10000

// ApplyRetention stages the deletion, into batch, of points for metric with a
// timestamp strictly before cutoff. cutoff is supplied by the caller -- the
// retention scheduler's leader, from its own clock at propose time -- and is
// applied exactly as given; this method never consults the wall clock, so
// every replica that applies the same (metric, cutoff) command deletes the
// identical set of points. Deletion is bounded by MaxRetentionDeletesPerApply:
// a metric with more expired points than the bound deletes only the oldest
// MaxRetentionDeletesPerApply of them, and the remainder is left for a later
// call. The scan reads through batch, so it sees points an earlier entry of
// the same apply batch already wrote.
//
// On the previous release's keys (SelectKeys) a point of another metric inside
// the key range is deleted and counted, as that release does.
func (s *Storage) ApplyRetention(batch storage.Batch, metric string, cutoff time.Time) error {
	if s.closed.Load() {
		return &ClosedError{}
	}
	if metric == "" {
		return &InvalidMetricError{}
	}

	previous, err := s.usesPreviousKeys(batch)
	if err != nil {
		return err
	}
	if !previous {
		if err := recordKeyLayout(batch); err != nil {
			return err
		}
	}

	keys := expiredPointRange(metric, cutoff, previous)
	iter := batch.NewIterator(keys.iteratorOptions())
	defer func() { _ = iter.Close() }()

	var toDelete [][]byte
	for ok := iter.SeekToFirst(); ok && iter.Valid() && len(toDelete) < MaxRetentionDeletesPerApply; ok = iter.Next() {
		key := iter.Key()
		if !previous && !keys.holds(key) {
			continue
		}
		toDelete = append(toDelete, cloneKey(key))
	}
	if err := iter.Error(); err != nil {
		return &ReadError{Err: err}
	}

	for _, key := range toDelete {
		if err := batch.Delete(key); err != nil {
			return &WriteError{Err: err}
		}
	}
	return nil
}

// ListMetrics returns the names of all indexed metrics whose names start with
// the given prefix. An empty prefix matches all metrics. Use limit to cap the
// number of returned names (0 means unlimited).
func (s *Storage) ListMetrics(prefix string, limit int) ([]string, error) {
	if s.closed.Load() {
		return nil, &ClosedError{}
	}

	lowerBound := []byte(KeyPrefixMetricIndex)
	upperBound := []byte(KeyPrefixMetricIndex + "\xff")
	if prefix != "" {
		lowerBound = []byte(KeyPrefixMetricIndex + prefix)
		upperBound = []byte(KeyPrefixMetricIndex + prefix + "\xff")
	}

	iter := s.reader.NewIterator(&storage.IteratorOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
		OnlyKeys:   true,
	})
	defer func() { _ = iter.Close() }()

	metrics := make([]string, 0)
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := string(iter.Key())
		if len(key) > len(KeyPrefixMetricIndex) {
			metric := key[len(KeyPrefixMetricIndex):]
			metrics = append(metrics, metric)
		}
		if limit > 0 && len(metrics) >= limit {
			break
		}
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Err: err}
	}
	return metrics, nil
}

// Aggregate computes an aggregation function over data points for a metric
// within the given time range, bucketed by the specified interval.
func (s *Storage) Aggregate(metric string, start, end time.Time, fn AggFunc, interval time.Duration) ([]AggResult, error) {
	if s.closed.Load() {
		return nil, &ClosedError{}
	}
	if metric == "" {
		return nil, &InvalidMetricError{}
	}
	if start.IsZero() || end.IsZero() {
		return nil, &InvalidTimestampError{}
	}
	if end.Before(start) {
		return nil, &InvalidTimeRangeError{Start: start, End: end}
	}

	previous, err := s.usesPreviousKeys(s.reader)
	if err != nil {
		return nil, err
	}
	keys := closedPointRange(metric, start, end, previous)

	iter := s.reader.NewIterator(keys.iteratorOptions())
	defer func() { _ = iter.Close() }()

	// Collect points into time buckets keyed by bucket index.
	type bucket struct {
		timestamp time.Time
		values    []float64
	}
	buckets := make(map[int64]*bucket)
	var bucketKeys []int64

	intervalNanos := int64(interval)

	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		if !keys.holds(iter.Key()) {
			continue
		}
		// A seal during the copy leaves Value nil with the seal on Error:
		// that is a retryable read failure, not a corrupt point.
		raw := iter.Value()
		if err := iter.Error(); err != nil {
			return nil, &ReadError{Err: err}
		}
		dp, err := decodeDataPoint(raw)
		if err != nil {
			return nil, err
		}

		var bucketIdx, bucketStart int64
		if intervalNanos > 0 {
			bucketIdx, bucketStart = timeBucket(dp.Timestamp.UnixNano(), intervalNanos)
		}
		b, exists := buckets[bucketIdx]
		if !exists {
			b = &bucket{
				timestamp: time.Unix(0, bucketStart).UTC(),
			}
			buckets[bucketIdx] = b
			bucketKeys = append(bucketKeys, bucketIdx)
		}
		b.values = append(b.values, dp.Value)
	}

	if err := iter.Error(); err != nil {
		return nil, &ReadError{Err: err}
	}

	// Sort bucket keys for deterministic chronological output.
	sort.Slice(bucketKeys, func(i, j int) bool {
		return bucketKeys[i] < bucketKeys[j]
	})

	results := make([]AggResult, 0, len(bucketKeys))
	for _, key := range bucketKeys {
		b := buckets[key]
		aggValue := computeAggregation(fn, b.values)
		results = append(results, AggResult{
			Timestamp: b.timestamp,
			Value:     aggValue,
			Count:     int64(len(b.values)),
		})
	}

	return results, nil
}

// Close marks the storage as closed. Subsequent operations will return
// a ClosedError. The underlying storage.Storage is not owned by Storage and
// is closed by whoever opened it.
func (s *Storage) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return &ClosedError{}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// cloneKey copies an iterator key, which is only valid until the next
// iterator operation, so it survives past the loop that collected it.
func cloneKey(k []byte) []byte {
	out := make([]byte, len(k))
	copy(out, k)
	return out
}

// updateMetricIndexInBatch stages a metric name into the metric index.
func (s *Storage) updateMetricIndexInBatch(batch storage.Batch, metric string) error {
	key := []byte(KeyPrefixMetricIndex + metric)
	if err := batch.Set(key, []byte{1}); err != nil {
		return &WriteError{Err: err}
	}
	return nil
}

// updateTagIndexesInBatch stages each tag key:value pair into the tag index.
func (s *Storage) updateTagIndexesInBatch(batch storage.Batch, tags map[string]string, previous bool) error {
	if len(tags) == 0 {
		return nil
	}
	tagKeys := make([]string, 0, len(tags))
	for k := range tags {
		tagKeys = append(tagKeys, k)
	}
	sort.Strings(tagKeys)

	for _, k := range tagKeys {
		if err := batch.Set(tagIndexKey(k, tags[k], previous), []byte{1}); err != nil {
			return &WriteError{Err: err}
		}
	}
	return nil
}

// buildDataPointKey constructs the previous release's key of a data point.
// Format: "ts:" + metric + ":" + timestamp_ns(8 bytes BE) + ":" + tag_hash(16 hex chars).
func buildDataPointKey(metric string, timestamp time.Time, tags map[string]string) []byte {
	tagHash := hashTags(tags)

	// "ts:" + metric + ":" + 8 bytes timestamp + ":" + 16 hex chars
	keyLen := len(KeyPrefixPoints) + len(metric) + 1 + 8 + 1 + 16
	key := make([]byte, 0, keyLen)

	key = append(key, KeyPrefixPoints...)
	key = append(key, metric...)
	key = append(key, ':')

	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(timestamp.UnixNano()))
	key = append(key, tsBuf[:]...)

	key = append(key, ':')
	key = appendHex(key, tagHash)

	return key
}

// pointKeySuffixLen is the length of what follows the timestamp in a point
// key: ':' and the 16 hex characters of the tag hash.
const pointKeySuffixLen = 1 + 16

// isOwnPointKey reports whether key, met in a scan of the previous release's
// keys that starts at rangeStart (a buildRangeStartKey result), is a point of
// the scanned metric.
//
// A metric name may contain ':', so the keys of "cpu:user" lie inside a wide
// time range of "cpu". Every key of a range shares the prefix "ts:<metric>:",
// so a point of another metric there has a name that continues past that ':'
// and a key longer than the scanned metric's own. The length alone therefore
// decides, exactly as comparing the metric stored in the value would, and it
// needs neither a value read nor a decode.
func isOwnPointKey(key, rangeStart []byte) bool {
	return len(key) == len(rangeStart)+pointKeySuffixLen
}

// buildRangeStartKey constructs a key prefix for range scans of the previous
// release's keys starting at the given metric and timestamp.
// Format: "ts:" + metric + ":" + timestamp_ns(8 bytes BE).
func buildRangeStartKey(metric string, t time.Time) []byte {
	keyLen := len(KeyPrefixPoints) + len(metric) + 1 + 8
	key := make([]byte, 0, keyLen)

	key = append(key, KeyPrefixPoints...)
	key = append(key, metric...)
	key = append(key, ':')

	var tsBuf [8]byte
	binary.BigEndian.PutUint64(tsBuf[:], uint64(t.UnixNano()))
	key = append(key, tsBuf[:]...)

	return key
}

// hashTags computes a deterministic FNV-1a 64-bit hash of the tag map.
// Keys are sorted for determinism. Each tag is written as "key:value;".
func hashTags(tags map[string]string) uint64 {
	if len(tags) == 0 {
		return 0
	}

	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	h := fnv.New64a()
	for _, k := range keys {
		_, _ = h.Write([]byte(k))
		_, _ = h.Write([]byte(":"))
		_, _ = h.Write([]byte(tags[k]))
		_, _ = h.Write([]byte(";"))
	}
	return h.Sum64()
}

// appendHex appends a uint64 as 16 lowercase hexadecimal characters to dst.
func appendHex(dst []byte, v uint64) []byte {
	const hexDigits = "0123456789abcdef"
	var buf [16]byte
	for i := 15; i >= 0; i-- {
		buf[i] = hexDigits[v&0xf]
		v >>= 4
	}
	return append(dst, buf[:]...)
}

// encodeDataPoint serializes a DataPoint to binary format:
// [metricLen:2 LE][metric][value:8 LE float64][timestampNano:8 LE][tagCount:2 LE][tags...]
// Each tag: [keyLen:2 LE][key][valLen:2 LE][val].
func encodeDataPoint(dp *DataPoint) ([]byte, error) {
	metricBytes := []byte(dp.Metric)
	metricLen := len(metricBytes)

	// Pre-compute total size for a single allocation.
	// 2 (metricLen) + metric + 8 (value) + 8 (timestamp) + 2 (tagCount)
	size := 2 + metricLen + 8 + 8 + 2
	for k, v := range dp.Tags {
		// 2 (keyLen) + key + 2 (valLen) + val
		size += 2 + len(k) + 2 + len(v)
	}

	buf := make([]byte, 0, size)

	// Metric length and metric.
	var tmp [8]byte
	binary.LittleEndian.PutUint16(tmp[:2], uint16(metricLen))
	buf = append(buf, tmp[:2]...)
	buf = append(buf, metricBytes...)

	// Value as float64 bits.
	binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(dp.Value))
	buf = append(buf, tmp[:]...)

	// Timestamp as nanoseconds.
	binary.LittleEndian.PutUint64(tmp[:], uint64(dp.Timestamp.UnixNano()))
	buf = append(buf, tmp[:]...)

	// Tag count.
	binary.LittleEndian.PutUint16(tmp[:2], uint16(len(dp.Tags)))
	buf = append(buf, tmp[:2]...)

	// Tags in sorted order for deterministic encoding.
	if len(dp.Tags) > 0 {
		tagKeys := make([]string, 0, len(dp.Tags))
		for k := range dp.Tags {
			tagKeys = append(tagKeys, k)
		}
		sort.Strings(tagKeys)

		for _, k := range tagKeys {
			v := dp.Tags[k]
			binary.LittleEndian.PutUint16(tmp[:2], uint16(len(k)))
			buf = append(buf, tmp[:2]...)
			buf = append(buf, k...)
			binary.LittleEndian.PutUint16(tmp[:2], uint16(len(v)))
			buf = append(buf, tmp[:2]...)
			buf = append(buf, v...)
		}
	}

	return buf, nil
}

// decodeDataPoint deserializes binary data back into a DataPoint.
func decodeDataPoint(data []byte) (*DataPoint, error) {
	// Minimum size: 2 (metricLen) + 0 (metric) + 8 (value) + 8 (timestamp) + 2 (tagCount) = 20
	const minSize = 20
	if len(data) < minSize {
		return nil, &DecodeError{Reason: "data too short"}
	}

	offset := 0

	// Metric length and metric.
	metricLen := int(binary.LittleEndian.Uint16(data[offset:]))
	offset += 2

	if offset+metricLen > len(data) {
		return nil, &DecodeError{Reason: "metric length exceeds data"}
	}
	metric := string(data[offset : offset+metricLen])
	offset += metricLen

	// Value.
	if offset+8 > len(data) {
		return nil, &DecodeError{Reason: "insufficient data for value"}
	}
	valueBits := binary.LittleEndian.Uint64(data[offset:])
	value := math.Float64frombits(valueBits)
	offset += 8

	// Timestamp.
	if offset+8 > len(data) {
		return nil, &DecodeError{Reason: "insufficient data for timestamp"}
	}
	tsNano := binary.LittleEndian.Uint64(data[offset:])
	timestamp := time.Unix(0, int64(tsNano)).UTC()
	offset += 8

	// Tag count.
	if offset+2 > len(data) {
		return nil, &DecodeError{Reason: "insufficient data for tag count"}
	}
	tagCount := int(binary.LittleEndian.Uint16(data[offset:]))
	offset += 2

	// Tags.
	var tags map[string]string
	if tagCount > 0 {
		tags = make(map[string]string, tagCount)
		for i := 0; i < tagCount; i++ {
			if offset+2 > len(data) {
				return nil, &DecodeError{Reason: "insufficient data for tag key length"}
			}
			keyLen := int(binary.LittleEndian.Uint16(data[offset:]))
			offset += 2

			if offset+keyLen > len(data) {
				return nil, &DecodeError{Reason: "tag key length exceeds data"}
			}
			tagKey := string(data[offset : offset+keyLen])
			offset += keyLen

			if offset+2 > len(data) {
				return nil, &DecodeError{Reason: "insufficient data for tag value length"}
			}
			valLen := int(binary.LittleEndian.Uint16(data[offset:]))
			offset += 2

			if offset+valLen > len(data) {
				return nil, &DecodeError{Reason: "tag value length exceeds data"}
			}
			tagVal := string(data[offset : offset+valLen])
			offset += valLen

			tags[tagKey] = tagVal
		}
	}

	return &DataPoint{
		Metric:    metric,
		Value:     value,
		Timestamp: timestamp,
		Tags:      tags,
	}, nil
}

// matchesTags returns true if the data point tags contain all the filter tags.
func matchesTags(dpTags, filterTags map[string]string) bool {
	for k, v := range filterTags {
		if dpTags == nil {
			return false
		}
		if dpVal, ok := dpTags[k]; !ok || dpVal != v {
			return false
		}
	}
	return true
}

// reverseDataPoints reverses a slice of DataPoint in place.
func reverseDataPoints(pts []DataPoint) {
	for i, j := 0, len(pts)-1; i < j; i, j = i+1, j-1 {
		// #nosec G602 -- the loop condition keeps 0 <= i < j < len(pts).
		pts[i], pts[j] = pts[j], pts[i]
	}
}

// computeAggregation applies the specified aggregation function to a set of values.
func computeAggregation(fn AggFunc, values []float64) float64 {
	if len(values) == 0 {
		return 0
	}

	// Map-based dispatch over switch statements per project conventions.
	type aggFn func([]float64) float64
	dispatch := map[AggFunc]aggFn{
		AggAvg:        aggAvg,
		AggSum:        aggSum,
		AggMin:        aggMin,
		AggMax:        aggMax,
		AggCount:      aggCount,
		AggPercentile: aggPercentile99,
		AggFirst:      aggFirst,
		AggLast:       aggLast,
	}

	if f, ok := dispatch[fn]; ok {
		return f(values)
	}
	return 0
}

// computeAggregationWithPercentile extends computeAggregation to support a
// custom percentile value when the aggregation function is AggPercentile.
func computeAggregationWithPercentile(fn AggFunc, values []float64, percentile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	if fn == AggPercentile {
		sorted := make([]float64, len(values))
		copy(sorted, values)
		sort.Float64s(sorted)
		idx := int(float64(len(sorted)-1) * percentile / 100.0)
		return sorted[idx]
	}
	return computeAggregation(fn, values)
}

// aggregatePoints computes an aggregation across a slice of DataPoint pointers.
func aggregatePoints(points []*DataPoint, fn AggFunc, percentile float64) float64 {
	if len(points) == 0 {
		return 0
	}
	values := make([]float64, len(points))
	for i, p := range points {
		values[i] = p.Value
	}
	return computeAggregationWithPercentile(fn, values, percentile)
}

// downsample buckets data points by the given interval and applies the
// aggregation function to each bucket, returning one aggregated DataPoint
// per bucket.
func downsample(points []*DataPoint, interval time.Duration, fn AggFunc, percentile float64) []*DataPoint {
	if len(points) == 0 || interval == 0 {
		return points
	}

	type bucket struct {
		start  int64
		points []*DataPoint
	}
	buckets := make(map[int64]*bucket)
	var bucketKeys []int64

	intervalNanos := int64(interval)
	for _, p := range points {
		idx, start := timeBucket(p.Timestamp.UnixNano(), intervalNanos)
		b, exists := buckets[idx]
		if !exists {
			b = &bucket{start: start}
			buckets[idx] = b
			bucketKeys = append(bucketKeys, idx)
		}
		b.points = append(b.points, p)
	}

	sort.Slice(bucketKeys, func(i, j int) bool {
		return bucketKeys[i] < bucketKeys[j]
	})

	result := make([]*DataPoint, 0, len(bucketKeys))
	for _, key := range bucketKeys {
		b := buckets[key]
		value := aggregatePoints(b.points, fn, percentile)
		result = append(result, &DataPoint{
			Metric:    b.points[0].Metric,
			Tags:      b.points[0].Tags,
			Value:     value,
			Timestamp: time.Unix(0, b.start).UTC(),
		})
	}
	return result
}

// timeBucket returns the number of the bucket that holds ns and the timestamp
// it starts at. Bucket 0 starts at 1970 and each is interval nanoseconds wide,
// so the ones before 1970 have negative numbers. The bucket of the smallest
// timestamps starts there when its own start is no timestamp.
func timeBucket(ns, interval int64) (number, start int64) {
	number = ns / interval
	if ns%interval < 0 {
		number--
		if number < math.MinInt64/interval {
			return number, math.MinInt64
		}
	}
	return number, number * interval
}

// groupAndAggregate partitions data points by the groupBy tag keys, then
// applies the aggregation function (and optional downsampling) within each
// group.
func groupAndAggregate(points []*DataPoint, groupBy []string, fn AggFunc, interval time.Duration, percentile float64) []*GroupedResult {
	if len(points) == 0 {
		return nil
	}

	groups := make(map[string]*GroupedResult)
	for _, p := range points {
		groupKey := buildGroupKey(p.Tags, groupBy)
		if groups[groupKey] == nil {
			groupTags := make(map[string]string)
			for _, k := range groupBy {
				groupTags[k] = p.Tags[k]
			}
			groups[groupKey] = &GroupedResult{
				Tags:   groupTags,
				Points: make([]*DataPoint, 0),
			}
		}
		groups[groupKey].Points = append(groups[groupKey].Points, p)
	}

	results := make([]*GroupedResult, 0, len(groups))
	for _, group := range groups {
		if interval > 0 {
			group.Points = downsample(group.Points, interval, fn, percentile)
		} else {
			value := aggregatePoints(group.Points, fn, percentile)
			group.AggregatedValue = &value
		}
		results = append(results, group)
	}
	return results
}

// buildGroupKey constructs a deterministic string key from the tag values
// corresponding to the groupBy keys.
func buildGroupKey(tags map[string]string, groupBy []string) string {
	var b []byte
	for i, k := range groupBy {
		if i > 0 {
			b = append(b, '|')
		}
		b = append(b, tags[k]...)
	}
	return string(b)
}

// encodeRetentionPolicy serializes a RetentionPolicy to a 17-byte binary
// format: [duration:8 LE][resolution:8 LE][aggregation:1].
func encodeRetentionPolicy(p *RetentionPolicy) ([]byte, error) {
	buf := make([]byte, 17)
	binary.LittleEndian.PutUint64(buf[0:], uint64(p.Duration))
	binary.LittleEndian.PutUint64(buf[8:], uint64(p.Resolution))
	buf[16] = byte(p.Aggregation)
	return buf, nil
}

// decodeRetentionPolicy deserializes a RetentionPolicy from its binary format.
func decodeRetentionPolicy(data []byte) (*RetentionPolicy, error) {
	if len(data) < 17 {
		return nil, &DecodeError{Reason: "retention policy data too short"}
	}
	return &RetentionPolicy{
		Duration:    time.Duration(binary.LittleEndian.Uint64(data[0:])),
		Resolution:  time.Duration(binary.LittleEndian.Uint64(data[8:])),
		Aggregation: AggFunc(data[16]),
	}, nil
}

// aggAvg computes the arithmetic mean.
func aggAvg(values []float64) float64 {
	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

// aggSum computes the sum.
func aggSum(values []float64) float64 {
	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum
}

// aggMin finds the minimum value.
func aggMin(values []float64) float64 {
	min := values[0]
	for _, v := range values[1:] {
		if v < min {
			min = v
		}
	}
	return min
}

// aggMax finds the maximum value.
func aggMax(values []float64) float64 {
	max := values[0]
	for _, v := range values[1:] {
		if v > max {
			max = v
		}
	}
	return max
}

// aggCount returns the count of values.
func aggCount(values []float64) float64 {
	return float64(len(values))
}

// aggPercentile99 computes the 99th percentile using nearest-rank method.
func aggPercentile99(values []float64) float64 {
	sorted := make([]float64, len(values))
	copy(sorted, values)
	sort.Float64s(sorted)
	idx := int(float64(len(sorted)-1) * 0.99)
	return sorted[idx]
}

// aggFirst returns the first value in the slice (earliest in time order).
func aggFirst(values []float64) float64 {
	return values[0]
}

// aggLast returns the last value in the slice (latest in time order).
func aggLast(values []float64) float64 {
	return values[len(values)-1]
}
