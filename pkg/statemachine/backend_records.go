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

package statemachine

import (
	"sort"

	"github.com/cespare/xxhash/v2"
)

// RecordVisitor receives one record from Backend.Records. The key and value
// slices are only valid for the duration of the call and must not be
// modified.
type RecordVisitor func(key, value []byte) error

// kvRecord is one key-value pair collected for an ordered visit.
type kvRecord struct {
	key   string
	value []byte
}

// visitSorted calls fn for every record in ascending bytewise key order and
// stops at the first error fn returns.
func visitSorted(recs []kvRecord, fn RecordVisitor) error {
	sort.Slice(recs, func(i, j int) bool { return recs[i].key < recs[j].key })
	for _, r := range recs {
		if err := fn([]byte(r.key), r.value); err != nil {
			return err
		}
	}
	return nil
}

// xxhashRecords is the GetHash every backend shares: xxhash over each
// record's key then value, in ascending key order.
func xxhashRecords(records func(RecordVisitor) error) (uint64, error) {
	h := xxhash.New()
	err := records(func(key, value []byte) error {
		_, _ = h.Write(key)
		_, _ = h.Write(value)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return h.Sum64(), nil
}
