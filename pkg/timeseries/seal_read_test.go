//go:build qrdb_ts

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
