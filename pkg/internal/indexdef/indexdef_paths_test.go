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

package indexdef

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// A name longer than the command's uint16 length prefix cannot be encoded:
// Record returns the encoder's error and no record.
func TestRecordRefusesAnOversizedName(t *testing.T) {
	name := strings.Repeat("n", 1<<16)
	rec, err := Record(name, "email", protocol.IndexCreateOptions{KeyOrder: true})
	if err == nil {
		t.Fatal("Record of a 65536-byte name: want an error, got nil")
	}
	if rec != nil {
		t.Fatalf("Record of a 65536-byte name: want no record, got %d bytes", len(rec))
	}
}

// UniqueConflict answers a conflict application error naming the index.
func TestUniqueConflictIsAConflictNamingTheIndex(t *testing.T) {
	msg, kind, ok := protocol.DecodeAppErrorKind(UniqueConflict("by_email"))
	if !ok {
		t.Fatal("UniqueConflict: payload is not an application error")
	}
	if kind != protocol.AppErrorConflict {
		t.Fatalf("UniqueConflict kind = %v, want AppErrorConflict", kind)
	}
	want := "unique index by_email: existing records hold duplicate values"
	if msg != want {
		t.Fatalf("UniqueConflict message = %q, want %q", msg, want)
	}
}
