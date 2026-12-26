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

package lease

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var errSealedAcrossCopy = errors.New("barrier sealed across the copy")

// sealAcrossCopyReader hands out iterators whose positioned entry reads as a
// seal landing between Valid and the copy: Key and Value nil, the seal on
// Error.
type sealAcrossCopyReader struct {
	*memory.MemoryStorage
}

func (r sealAcrossCopyReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return sealAcrossCopyIterator{Iterator: r.MemoryStorage.NewIterator(opts)}
}

type sealAcrossCopyIterator struct {
	storage.Iterator
}

func (sealAcrossCopyIterator) Key() []byte   { return nil }
func (sealAcrossCopyIterator) Value() []byte { return nil }
func (sealAcrossCopyIterator) Error() error  { return errSealedAcrossCopy }

// A restore whose iterator loses its entry to a seal reports the seal as a
// table read failure, never a slice-bounds panic on the nil key.
func TestRestore_SealAcrossKeyCopyReportsTheSeal(t *testing.T) {
	st := memory.NewStorage()
	persistedLessor(t, st)
	lr := NewLessor()
	var tre *TableReadError
	err := lr.Restore(sealAcrossCopyReader{st})
	if !errors.As(err, &tre) || !errors.Is(err, errSealedAcrossCopy) {
		t.Fatalf("Restore error = %v, want *TableReadError wrapping the seal", err)
	}
}
