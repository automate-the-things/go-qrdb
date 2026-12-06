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

package audit

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

var errSealedMidCopy = errors.New("barrier sealed across the copy")

// sealMidCopyReader hands out iterators whose positioned entry reads as a seal
// landing during the copy: Value (and, unless keyOK, Key) returns nil and
// Error returns the seal, as the pebble iterator does.
type sealMidCopyReader struct {
	storage.Storage
	keyOK bool
}

func (r sealMidCopyReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return sealMidCopyIterator{Iterator: r.Storage.NewIterator(opts), keyOK: r.keyOK}
}

type sealMidCopyIterator struct {
	storage.Iterator
	keyOK bool
}

func (it sealMidCopyIterator) Key() []byte {
	if it.keyOK {
		return it.Iterator.Key()
	}
	return nil
}
func (sealMidCopyIterator) Value() []byte { return nil }
func (sealMidCopyIterator) Error() error  { return errSealedMidCopy }

func sealTestStore(t *testing.T) storage.Storage {
	t.Helper()
	store := memory.NewStorage()
	c := NewChain()
	for i := 0; i < 2; i++ {
		if _, err := c.Append(store, "acme", fixedEvent(i, "acme")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	return store
}

// A seal during the value copy is the retryable read failure, never a
// corrupt event record (Codex round 9 finding 12, #1804).
func TestChain_Query_SealMidCopyIsAReadFailure(t *testing.T) {
	store := sealTestStore(t)
	for _, keyOK := range []bool{true, false} {
		_, err := NewChain().Query(sealMidCopyReader{Storage: store, keyOK: keyOK}, "acme", Filter{Limit: 10})
		var tre *vlog.TableReadError
		if !errors.As(err, &tre) || !errors.Is(err, errSealedMidCopy) {
			t.Fatalf("keyOK=%v: Query error = %v, want *TableReadError wrapping the seal", keyOK, err)
		}
	}
}

func TestChain_Verify_SealMidCopyIsAReadFailure(t *testing.T) {
	store := sealTestStore(t)
	c := NewChain()
	if err := c.Restore(store); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	for _, keyOK := range []bool{true, false} {
		_, err := c.Verify(sealMidCopyReader{Storage: store, keyOK: keyOK}, "acme")
		var tre *vlog.TableReadError
		if !errors.As(err, &tre) || !errors.Is(err, errSealedMidCopy) {
			t.Fatalf("keyOK=%v: Verify error = %v, want *TableReadError wrapping the seal", keyOK, err)
		}
	}
}
