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

package service

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestEncodeTxnOp_RefusesOpenEndWithoutRangeEnd pins that an op marked
// OpenEnd with no range end, a range every confinement check would read as
// a single key, is refused before it is proposed.
func TestEncodeTxnOp_RefusesOpenEndWithoutRangeEnd(t *testing.T) {
	for _, typ := range []OpType{OpGet, OpRange, OpDelete} {
		_, err := encodeTxnOp(Op{Type: typ, Key: []byte("k"), OpenEnd: true}, true)
		var invalid *InvalidKeyError
		if !errors.As(err, &invalid) {
			t.Fatalf("op %v open end without a range end: err = %v, want *InvalidKeyError", typ, err)
		}
	}
}

// TestHardConfined_OpenEndWithoutRangeEnd pins that an open-ended op is
// judged as the range it reads, whatever its range end says.
func TestHardConfined_OpenEndWithoutRangeEnd(t *testing.T) {
	ops := []Op{{Type: OpDelete, Key: []byte{0x01}, OpenEnd: true}}
	if !opsOrComparesTouchHardConfined(nil, ops) {
		t.Fatal("an open delete from 0x01 with no range end was not seen to reach the hard-confined keys")
	}
}

// TestReadOptionsOf_SQLiteNamespace pins that a ranged delete excluding
// SQLite carries its namespace to the store, and that one not excluding it
// carries none.
func TestReadOptionsOf_SQLiteNamespace(t *testing.T) {
	ro, ok := readOptionsOf(Op{Type: OpDelete, Key: []byte("t/d/a"), RangeEnd: []byte("t/d/z"), ExcludeSQLite: true, SQLiteNamespace: []byte("t/d/")})
	if !ok || ro != (protocol.ReadOptions{ExcludeSQLite: true, SQLiteNamespace: "t/d/"}) {
		t.Fatalf("readOptionsOf = %+v, %v; want ExcludeSQLite in t/d/", ro, ok)
	}
	ro, ok = readOptionsOf(Op{Type: OpDelete, Key: []byte("t/d/a"), RangeEnd: []byte("t/d/z"), SQLiteNamespace: []byte("t/d/")})
	if ok || ro.SQLiteNamespace != "" {
		t.Fatalf("readOptionsOf without ExcludeSQLite = %+v, %v; want no options", ro, ok)
	}
}
