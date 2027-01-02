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

package audit

import (
	"reflect"
	"testing"
)

// TestDestinationIDs proves each destination is named by what it is, not
// by its position, and a repeated name is made unique in order.
func TestDestinationIDs(t *testing.T) {
	dir := t.TempDir()
	file, err := NewFileLogger(dir + "/audit.log")
	if err != nil {
		t.Fatalf("NewFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	sink := NewAggregateLogger(NewSlogSink(), NewAggregateLogger(file, NewRingBuffer(4)), NewRingBuffer(4), NewNoopLogger())
	got := DestinationIDs(Destinations(sink))
	want := []string{"slog", "file:" + dir + "/audit.log", "ring", "ring#2", "noop"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DestinationIDs = %v, want %v", got, want)
	}
	if DestinationID(nil) != "" {
		t.Fatal("DestinationID(nil) is not empty")
	}
}
