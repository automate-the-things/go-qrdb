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
	"bytes"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// RebuildTagIndex writes the tag index for every data point stored in stg, in
// one batch: the entry of each tag under the keys the point itself has.
//
// The tag index carries no metric and no tenant prefix, so a backup unit
// cannot own it: a strict tenant's tag values would sit in whichever unit
// holds the index. A standalone backup therefore never carries the index,
// and a restore rebuilds it from the points it brought back, which each
// carry their own tags. Entries already present are rewritten unchanged; an
// entry no point carries any more is left in place.
//
// A scan that fails returns a *ReadError, or a *DecodeError for a corrupt
// point, and writes nothing. A batch that fails returns a *WriteError.
func RebuildTagIndex(stg storage.Storage) (err error) {
	entries, err := scanPointTags(stg)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	b := stg.Batch()
	defer func() {
		if cerr := b.Close(); cerr != nil && err == nil {
			err = &WriteError{Err: cerr}
		}
	}()
	for key := range entries {
		if serr := b.Set([]byte(key), []byte{1}); serr != nil {
			return &WriteError{Err: errors.Join(serr, b.Rollback())}
		}
	}
	if cerr := b.Commit(); cerr != nil {
		return &WriteError{Err: cerr}
	}
	return nil
}

// scanPointTags returns the distinct tag index keys of every data point
// stored in stg.
func scanPointTags(stg storage.Storage) (entries map[string]struct{}, err error) {
	it := stg.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte(KeyPrefixPoints),
		UpperBound: storage.PrefixEnd([]byte(KeyPrefixPoints)),
	})
	defer func() {
		if cerr := it.Close(); cerr != nil && err == nil {
			entries, err = nil, &ReadError{Err: cerr}
		}
	}()
	entries = make(map[string]struct{})
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		key := it.Key()
		if bytes.Equal(key, layoutRecordKey) {
			continue // the one key under the prefix that is no point
		}
		// A seal during the copy leaves Value nil with the seal on Error:
		// that is a retryable read failure, not a corrupt point.
		raw := it.Value()
		if ierr := it.Error(); ierr != nil {
			return nil, &ReadError{Err: ierr}
		}
		p, derr := decodeDataPoint(raw)
		if derr != nil {
			return nil, derr
		}
		previous := !bytes.Equal(key, compoundPointKey(p.Metric, p.Timestamp, p.Tags))
		for name, value := range p.Tags {
			entries[string(tagIndexKey(name, value, previous))] = struct{}{}
		}
	}
	if ierr := it.Error(); ierr != nil {
		return nil, &ReadError{Err: ierr}
	}
	return entries, nil
}
