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

package index

import (
	"strings"
	"testing"
)

// NameRangeCollision reports an index whose key range a new name shares, in
// both directions, as the least colliding name, and nothing for the name
// itself or a name extended without ':' (go-qrdb#2753).
func TestNameRangeCollision(t *testing.T) {
	held := map[string]struct{}{"a": {}, "ab": {}, "x:y:z": {}, "x:y": {}, "t/d/u": {}}
	for _, tt := range []struct {
		name  string
		other string
		hit   bool
	}{
		{name: "a:b", other: "a", hit: true},
		{name: "a:", other: "a", hit: true},
		{name: "x", other: "x:y", hit: true},
		{name: "x:y:z:w", other: "x:y", hit: true},
		{name: "a"},
		{name: "abc"},
		{name: "t/d"},
		{name: "b"},
	} {
		other, hit := NameRangeCollision(tt.name, held)
		if hit != tt.hit || other != tt.other {
			t.Errorf("NameRangeCollision(%q) = (%q, %v), want (%q, %v)", tt.name, other, hit, tt.other, tt.hit)
		}
	}
	if other, hit := NameRangeCollision("a", map[string]int{}); hit || other != "" {
		t.Errorf("NameRangeCollision over no indexes = (%q, %v), want none", other, hit)
	}
	msg := NameRangeConflictMessage("a:b", "a")
	if !strings.Contains(msg, `"a:b"`) || !strings.Contains(msg, `"a"`) {
		t.Errorf("NameRangeConflictMessage = %q, want both names", msg)
	}
}
