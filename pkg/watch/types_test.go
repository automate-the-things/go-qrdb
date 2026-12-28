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

package watch

import "testing"

func TestApplyWatchOptionsDefaults(t *testing.T) {
	opts := ApplyWatchOptions(nil)
	if opts.StartRevision != 0 {
		t.Errorf("default StartRevision = %d, want 0", opts.StartRevision)
	}
	if opts.PrevKV {
		t.Error("default PrevKV = true, want false")
	}
	if opts.ProgressNotify {
		t.Error("default ProgressNotify = true, want false")
	}
	if len(opts.Filters) != 0 {
		t.Errorf("default Filters = %v, want empty", opts.Filters)
	}
}

func TestApplyWatchOptionsWithFilters(t *testing.T) {
	opts := ApplyWatchOptions([]WatchOption{WithFilters(WatchFilterNoPut, WatchFilterNoDelete)})
	if len(opts.Filters) != 2 {
		t.Fatalf("Filters length = %d, want 2", len(opts.Filters))
	}
	if opts.Filters[0] != WatchFilterNoPut {
		t.Errorf("Filters[0] = %d, want WatchFilterNoPut", opts.Filters[0])
	}
	if opts.Filters[1] != WatchFilterNoDelete {
		t.Errorf("Filters[1] = %d, want WatchFilterNoDelete", opts.Filters[1])
	}
}

func TestApplyWatchOptionsWithMultipleOptions(t *testing.T) {
	opts := ApplyWatchOptions([]WatchOption{
		WithStartRevision(42),
		WithPrevKV(),
		WithProgressNotify(),
		WithFilters(WatchFilterNoPut),
	})
	if opts.StartRevision != 42 {
		t.Errorf("StartRevision = %d, want 42", opts.StartRevision)
	}
	if !opts.PrevKV {
		t.Error("PrevKV = false, want true")
	}
	if !opts.ProgressNotify {
		t.Error("ProgressNotify = false, want true")
	}
	if len(opts.Filters) != 1 || opts.Filters[0] != WatchFilterNoPut {
		t.Errorf("Filters = %v, want [WatchFilterNoPut]", opts.Filters)
	}
}
