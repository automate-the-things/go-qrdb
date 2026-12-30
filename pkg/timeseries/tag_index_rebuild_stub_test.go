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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var (
	errStubIter  = errors.New("iterator failed")
	errStubClose = errors.New("iterator close failed")
)

type stubFaultStorage struct {
	storage.Storage
	iterErr, closeErr error
}

func (s stubFaultStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return stubFaultIterator{Iterator: s.Storage.NewIterator(opts), err: s.iterErr, closeErr: s.closeErr}
}

type stubFaultIterator struct {
	storage.Iterator
	err, closeErr error
}

func (it stubFaultIterator) Error() error {
	return errors.Join(it.err, it.Iterator.Error())
}

func (it stubFaultIterator) Close() error {
	return errors.Join(it.closeErr, it.Iterator.Close())
}

// A build without time-series support passes a store with no data point, and
// refuses one whose points it cannot index.
func TestStubRebuildTagIndex(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	// The neighbours of the point prefix are no data points.
	for _, k := range []string{"ts", "ts;", KeyPrefixMetricIndex + "cpu"} {
		if err := stg.Set([]byte(k), []byte{1}); err != nil {
			t.Fatalf("Set %q: %v", k, err)
		}
	}
	if err := RebuildTagIndex(stg); err != nil {
		t.Fatalf("RebuildTagIndex without points = %v, want nil", err)
	}
	if err := stg.Set([]byte(KeyPrefixPoints+"cpu"), []byte{1}); err != nil {
		t.Fatalf("Set point: %v", err)
	}
	if err := RebuildTagIndex(stg); !errors.Is(err, ErrNotCompiled) {
		t.Fatalf("RebuildTagIndex with a point = %v, want ErrNotCompiled", err)
	}
}

// A scan that fails is never read as "no points".
func TestStubRebuildTagIndex_ScanErrorIsReadError(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	for name, tc := range map[string]struct {
		stg  stubFaultStorage
		want error
	}{
		"iterate": {stubFaultStorage{Storage: stg, iterErr: errStubIter}, errStubIter},
		"close":   {stubFaultStorage{Storage: stg, closeErr: errStubClose}, errStubClose},
	} {
		t.Run(name, func(t *testing.T) {
			err := RebuildTagIndex(tc.stg)
			var re *ReadError
			if !errors.As(err, &re) || !errors.Is(err, tc.want) {
				t.Fatalf("RebuildTagIndex = %v, want *ReadError wrapping %v", err, tc.want)
			}
		})
	}
}
