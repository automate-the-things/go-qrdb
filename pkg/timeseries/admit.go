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

import "github.com/jeremyhahn/go-qrdb/pkg/storage"

// AdmitMetrics reports whether a write naming metrics may apply over r
// without the shard holding more than maxMetrics distinct metric names. A
// maxMetrics of zero is no cap.
//
// It runs in the apply path, over the reader the write itself goes through
// (a batch reads its own writes), so every replica decides it from the same
// replicated state in log order: two writes proposed through different nodes
// cannot both pass a cap that only one of them fits under. A write naming
// only metrics the shard already holds is always admitted.
func AdmitMetrics(r storage.Reader, metrics []string, maxMetrics uint32) error {
	if maxMetrics == 0 || len(metrics) == 0 {
		return nil
	}
	fresh := make(map[string]struct{}, len(metrics))
	for _, metric := range metrics {
		if metric == "" {
			continue
		}
		if _, seen := fresh[metric]; seen {
			continue
		}
		held, err := r.Get([]byte(KeyPrefixMetricIndex + metric))
		if err != nil {
			return &ReadError{Err: err}
		}
		if held == nil {
			fresh[metric] = struct{}{}
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	if uint64(len(fresh)) > uint64(maxMetrics) {
		return &MetricLimitError{Max: maxMetrics}
	}
	room := int(maxMetrics) - len(fresh)
	held, err := countMetrics(r, room+1)
	if err != nil {
		return err
	}
	if held > room {
		return &MetricLimitError{Max: maxMetrics}
	}
	return nil
}

// countMetrics counts the metric names r holds, stopping at limit.
func countMetrics(r storage.Reader, limit int) (int, error) {
	iter := r.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte(KeyPrefixMetricIndex),
		UpperBound: []byte(KeyPrefixMetricIndex + "\xff"),
		OnlyKeys:   true,
	})
	defer func() { _ = iter.Close() }()

	held := 0
	for ok := iter.SeekToFirst(); ok && iter.Valid() && held < limit; ok = iter.Next() {
		if len(iter.Key()) > len(KeyPrefixMetricIndex) {
			held++
		}
	}
	if err := iter.Error(); err != nil {
		return 0, &ReadError{Err: err}
	}
	return held, nil
}
