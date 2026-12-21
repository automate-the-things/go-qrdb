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
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestEncodeTxnOp_CountOnly sends a count-only read's read options
// (protocol.OpFlagReadOptions) in the extended format,
// makes the transaction extended, and leaves a write's encoding unchanged.
func TestEncodeTxnOp_CountOnly(t *testing.T) {
	for _, typ := range []OpType{OpGet, OpRange} {
		op := Op{Type: typ, Key: []byte("a"), RangeEnd: []byte("z"), CountOnly: true}
		if typ == OpGet {
			op.RangeEnd = nil
		}
		got, err := encodeTxnOp(op, true)
		if err != nil {
			t.Fatalf("encodeTxnOp(%v): %v", typ, err)
		}
		if got[len(got)-1] != protocol.OpFlagReadOptions {
			t.Fatalf("encodeTxnOp(%v) ends %#x, want the read options flag", typ, got[len(got)-1])
		}
		if !shapeOf(nil, []Op{op}).ext {
			t.Fatalf("a count-only %v does not make the transaction extended", typ)
		}
	}
	put := Op{Type: OpPut, Key: []byte("a"), Value: []byte("v")}
	plain, err := encodeTxnOp(put, true)
	if err != nil {
		t.Fatalf("encodeTxnOp(put): %v", err)
	}
	put.CountOnly = true
	flagged, err := encodeTxnOp(put, true)
	if err != nil {
		t.Fatalf("encodeTxnOp(count-only put): %v", err)
	}
	if !bytes.Equal(plain, flagged) {
		t.Fatal("count_only changed a put's encoding")
	}
}
