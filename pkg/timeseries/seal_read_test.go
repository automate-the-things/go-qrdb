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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var errSealedMidCopy = errors.New("barrier sealed across the copy")

// sealMidCopyReader hands out iterators whose positioned entry reads as a seal
// landing during the value copy: Value returns nil and Error returns the
// seal, as the pebble iterator does.
type sealMidCopyReader struct {
	storage.Storage
}

func (r sealMidCopyReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return sealMidCopyIterator{Iterator: r.Storage.NewIterator(opts)}
}

type sealMidCopyIterator struct {
	storage.Iterator
}

func (sealMidCopyIterator) Value() []byte { return nil }
func (sealMidCopyIterator) Error() error  { return errSealedMidCopy }

// sealAtKeyIterator is valid until its key is read: the seal lands during that
// copy, so Key returns nil, nothing follows and Error returns the seal, as
// the pebble iterator does.
type sealAtKeyIterator struct {
	storage.Iterator
	sealed bool
}

func (i *sealAtKeyIterator) Key() []byte   { i.sealed = true; return nil }
func (i *sealAtKeyIterator) Value() []byte { return nil }
func (i *sealAtKeyIterator) Valid() bool   { return !i.sealed && i.Iterator.Valid() }
func (i *sealAtKeyIterator) Next() bool    { return !i.sealed && i.Iterator.Next() }
func (i *sealAtKeyIterator) Error() error {
	if i.sealed {
		return errSealedMidCopy
	}
	return i.Iterator.Error()
}

type sealAtKeyReader struct {
	storage.Storage
}

func (r sealAtKeyReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &sealAtKeyIterator{Iterator: r.Storage.NewIterator(opts)}
}

type sealAtKeyBatch struct {
	storage.Batch
}

func (b sealAtKeyBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &sealAtKeyIterator{Iterator: b.Batch.NewIterator(opts)}
}

// A seal while a point's key is copied leaves an empty key: the operation
// reports the seal, on either layout, and does not index into the key.
func TestStorage_SealAtKeyIsAReadFailure(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	s, err := New(stg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base := ts(2026, 2, 24, 10, 0, 0)
	_ = write(t, s, "cpu.usage", 10.0, base, nil)
	v := s.View(sealAtKeyReader{stg})

	check := func(name string, err error) {
		t.Helper()
		var re *ReadError
		if !errors.As(err, &re) || !errors.Is(err, errSealedMidCopy) {
			t.Fatalf("%s error = %v, want *ReadError wrapping the seal", name, err)
		}
	}
	_, err = v.Query("cpu.usage", base, base)
	check("Query", err)
	_, err = v.QueryRich(&QueryRequest{Metric: "cpu.usage", StartTime: base, EndTime: base})
	check("QueryRich", err)
	_, err = v.Aggregate("cpu.usage", base, base, AggSum, time.Hour)
	check("Aggregate", err)

	batch := sealAtKeyBatch{stg.Batch()}
	defer func() { _ = batch.Close() }()
	check("DeleteSeries", s.DeleteSeries(batch, &DeleteRequest{Metric: "cpu.usage", StartTime: base, EndTime: base}))
	check("ApplyRetention", s.ApplyRetention(batch, "cpu.usage", base.Add(time.Hour)))
}

// A seal during the value copy is the retryable read failure, never a
// corrupt data point (Codex round 9 finding 12, #1804).
func TestStorage_SealMidCopyIsAReadFailure(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	s, err := New(stg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	base := ts(2026, 2, 24, 10, 0, 0)
	_ = write(t, s, "cpu.usage", 10.0, base, nil)
	v := s.View(sealMidCopyReader{stg})

	check := func(name string, err error) {
		t.Helper()
		var re *ReadError
		if !errors.As(err, &re) || !errors.Is(err, errSealedMidCopy) {
			t.Fatalf("%s error = %v, want *ReadError wrapping the seal", name, err)
		}
	}
	_, err = v.Query("cpu.usage", base, base)
	check("Query", err)
	_, err = v.QueryRich(&QueryRequest{Metric: "cpu.usage", StartTime: base, EndTime: base})
	check("QueryRich", err)
	_, err = v.Aggregate("cpu.usage", base, base, AggSum, time.Hour)
	check("Aggregate", err)
}
