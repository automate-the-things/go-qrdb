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

package store

import (
	"bytes"
	"encoding/binary"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// pebbleStateDigest is the state digest of one Pebble snapshot: every record
// SaveSnapshot would carry, with the applied index read from the same
// snapshot. Update commits the applied index in the same batch as the entry's
// writes, so the snapshot holds both or neither.
func pebbleStateDigest(snap *pebble.Snapshot) (statedigest.Digest, error) {
	iter, err := snap.NewIter(nil)
	if err != nil {
		return statedigest.Digest{}, &ReadError{Err: err}
	}
	defer func() { _ = iter.Close() }()

	b := statedigest.NewBuilder()
	var applied uint64
	value := iter.ValueAndErr
	for iter.First(); iter.Valid(); iter.Next() {
		if err := addDigestRecord(b, &applied, iter.Key(), value); err != nil {
			return statedigest.Digest{}, err
		}
	}
	if err := iter.Error(); err != nil {
		return statedigest.Digest{}, &ReadError{Err: err}
	}
	return b.Finish(applied), nil
}

// readerStateDigest is the state digest of r, exactly as pebbleStateDigest
// computes it for a Pebble snapshot. The mvcc state machine reads it from its
// published readView, so a batch Update has committed but not yet published
// is in neither its applied index nor its records.
func readerStateDigest(r storage.Reader) (statedigest.Digest, error) {
	iter := r.NewIterator(nil)
	defer func() { _ = iter.Close() }()

	b := statedigest.NewBuilder()
	var applied uint64
	// A value read that fails reports through Error, never by a panic or a
	// nil value hashed as though it were the record's contents.
	value := func() ([]byte, error) {
		v := iter.Value()
		if err := iter.Error(); err != nil {
			return nil, err
		}
		return v, nil
	}
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		if err := addDigestRecord(b, &applied, iter.Key(), value); err != nil {
			return statedigest.Digest{}, err
		}
	}
	if err := iter.Error(); err != nil {
		return statedigest.Digest{}, &ReadError{Err: err}
	}
	return b.Finish(applied), nil
}

// addDigestRecord adds the record at key k to b, or, for the applied-index
// marker, decodes it into applied instead. A node-local key is skipped.
// value reads the record's value and is called only for a record the digest
// uses.
func addDigestRecord(b *statedigest.Builder, applied *uint64, k []byte, value func() ([]byte, error)) error {
	if bytes.Equal(k, []byte(metaKeyLastApplied)) {
		v, err := value()
		if err != nil {
			return &ReadError{Key: metaKeyLastApplied, Err: err}
		}
		*applied = decodeLastApplied(v)
		return nil
	}
	if isNodeLocalKey(k) {
		return nil
	}
	v, err := value()
	if err != nil {
		return &ReadError{Err: err}
	}
	return b.Add(k, v)
}

// decodeLastApplied decodes a persisted last-applied index. A value of the
// wrong length reads as zero, the rule Open has always applied to it.
func decodeLastApplied(v []byte) uint64 {
	if len(v) != 8 {
		return 0
	}
	return binary.LittleEndian.Uint64(v)
}
