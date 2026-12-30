//go:build !qrdb_ts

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
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// RebuildTagIndex has nothing to rebuild when stg holds no data point, which
// is all a build without time-series support ever writes. A restore can bring
// back points another build wrote; this build cannot decode their tags, so it
// returns ErrNotCompiled rather than report an index it did not rebuild. A
// scan that fails returns a *ReadError.
func RebuildTagIndex(stg storage.Storage) (err error) {
	it := stg.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte(KeyPrefixPoints),
		UpperBound: storage.PrefixEnd([]byte(KeyPrefixPoints)),
		OnlyKeys:   true,
	})
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			err = &ReadError{Err: cerr}
		}
	}()
	found := it.SeekToFirst()
	if ierr := it.Error(); ierr != nil {
		return &ReadError{Err: ierr}
	}
	if found {
		return ErrNotCompiled
	}
	return nil
}
