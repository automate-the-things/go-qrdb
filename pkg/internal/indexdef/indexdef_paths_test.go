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
