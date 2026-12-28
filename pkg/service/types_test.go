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

package service

import "testing"

func TestApplyRangeOptionsDefaults(t *testing.T) {
	opts := ApplyRangeOptions(nil)
	if opts.Limit != 0 {
		t.Errorf("default Limit = %d, want 0", opts.Limit)
	}
	if opts.Revision != 0 {
		t.Errorf("default Revision = %d, want 0", opts.Revision)
	}
	if opts.CountOnly {
		t.Error("default CountOnly = true, want false")
	}
	if opts.KeysOnly {
		t.Error("default KeysOnly = true, want false")
	}
}

func TestApplyRangeOptionsWithLimit(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithLimit(100)})
	if opts.Limit != 100 {
		t.Errorf("Limit = %d, want 100", opts.Limit)
	}
}

func TestApplyRangeOptionsWithRevision(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithRevision(42)})
	if opts.Revision != 42 {
		t.Errorf("Revision = %d, want 42", opts.Revision)
	}
}

func TestApplyRangeOptionsWithCountOnly(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithCountOnly()})
	if !opts.CountOnly {
		t.Error("CountOnly = false, want true")
	}
}

func TestApplyRangeOptionsWithKeysOnly(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithKeysOnly()})
	if !opts.KeysOnly {
		t.Error("KeysOnly = false, want true")
	}
}

func TestApplyRangeOptionsWithSort(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithSort(SortDescend, SortByModRevision)})
	if opts.SortOrder != SortDescend {
		t.Errorf("SortOrder = %d, want SortDescend", opts.SortOrder)
	}
	if opts.SortTarget != SortByModRevision {
		t.Errorf("SortTarget = %d, want SortByModRevision", opts.SortTarget)
	}
}
