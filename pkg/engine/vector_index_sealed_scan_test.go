// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// sealAcrossCopyStorage hands out iterators whose positioned entry reads as a
// seal landing between Valid and the copy: Key and Value nil, the seal on Error.
type sealAcrossCopyStorage struct {
	storage.Storage
	err error
}

func (s *sealAcrossCopyStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &sealAcrossCopyIterator{Iterator: s.Storage.NewIterator(opts), err: s.err}
}

type sealAcrossCopyIterator struct {
	storage.Iterator
	err error
}

func (it *sealAcrossCopyIterator) Key() []byte   { return nil }
func (it *sealAcrossCopyIterator) Value() []byte { return nil }
func (it *sealAcrossCopyIterator) Error() error  { return it.err }

// A namespace scan whose iterator loses its key to a seal reports the seal,
// never a slice-bounds panic or a partial map.
func TestListVectorNamespaces_SealAcrossKeyCopyReportsTheSeal(t *testing.T) {
	pstg, err := pebblestore.New(pebblestore.TestConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("pebblestore.New: %v", err)
	}
	defer func() { _ = pstg.Close() }()
	key := append(append([]byte{}, vector.NamespacePrefix()...), "ns"...)
	if err := pstg.Set(key, []byte("record")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	sealed := &pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed}
	out, err := listVectorNamespaces(&sealAcrossCopyStorage{Storage: pstg, err: sealed})
	if !errors.Is(err, sealed) {
		t.Fatalf("listVectorNamespaces err = %v; want the seal", err)
	}
	if out != nil {
		t.Fatalf("listVectorNamespaces returned a partial map %v", out)
	}
}

// TestRebuildIndexFromStore_SealAcrossKeyCopyReportsTheSeal checks a seal
// landing while the rebuild copies a vector key is reported as the seal,
// not as a malformed vector record (finding 13, #1868).
func TestRebuildIndexFromStore_SealAcrossKeyCopyReportsTheSeal(t *testing.T) {
	pstg, err := pebblestore.New(pebblestore.TestConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("pebblestore.New: %v", err)
	}
	defer func() { _ = pstg.Close() }()
	key := append(append([]byte{}, vector.VectorPrefix("ns")...), "id-1"...)
	if err := pstg.Set(key, []byte("record")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	sealed := &pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed}
	if err := rebuildIndexFromStore(&sealAcrossCopyStorage{Storage: pstg, err: sealed}, "ns", nil); !errors.Is(err, sealed) {
		t.Fatalf("rebuildIndexFromStore err = %v; want the seal", err)
	}
}

// reusedKeyStorage serves iterators whose Value overwrites the buffer the
// last Key returned, as an iterator may once it reads again.
type reusedKeyStorage struct {
	storage.Storage
}

func (s *reusedKeyStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &reusedKeyIterator{Iterator: s.Storage.NewIterator(opts)}
}

type reusedKeyIterator struct {
	storage.Iterator
	buf []byte
}

func (it *reusedKeyIterator) Key() []byte {
	it.buf = append(it.buf[:0], it.Iterator.Key()...)
	return it.buf
}

func (it *reusedKeyIterator) Value() []byte {
	for i := range it.buf {
		it.buf[i] = 'X'
	}
	return it.Iterator.Value()
}

// TestListVectorNamespaces_KeyCopiedBeforeValue checks the namespace name is
// copied out of the key before the iterator reads the value (finding 14,
// #1868).
func TestListVectorNamespaces_KeyCopiedBeforeValue(t *testing.T) {
	pstg, err := pebblestore.New(pebblestore.TestConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("pebblestore.New: %v", err)
	}
	defer func() { _ = pstg.Close() }()
	rec, err := vector.EncodeNamespaceRecord(vector.NamespaceRecord{Dimension: 2})
	if err != nil {
		t.Fatalf("EncodeNamespaceRecord: %v", err)
	}
	key := append(append([]byte{}, vector.NamespacePrefix()...), "ns"...)
	if err := pstg.Set(key, rec); err != nil {
		t.Fatalf("Set: %v", err)
	}
	out, err := listVectorNamespaces(&reusedKeyStorage{Storage: pstg})
	if err != nil {
		t.Fatalf("listVectorNamespaces: %v", err)
	}
	if _, ok := out["ns"]; !ok || len(out) != 1 {
		t.Fatalf("listVectorNamespaces = %v; want only namespace ns", out)
	}
}
