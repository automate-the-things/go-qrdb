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
