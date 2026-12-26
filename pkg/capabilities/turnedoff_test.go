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

package capabilities

import "testing"

// TestTurnedOff_MarksOnlyTheNamedKey: a mark names its own key, leaves the
// profile it was made from alone, and survives sealing and copying, since the
// report and the refusal read it from copies of one profile.
func TestTurnedOff_MarksOnlyTheNamedKey(t *testing.T) {
	Reset()
	t.Cleanup(Reset)

	base := Capabilities{Mode: ModeRaft, Watch: true}
	watchOff := WithTurnedOff(base, "watch.enabled")
	bothOff := WithTurnedOff(watchOff, "lease.enabled")
	otherOff := WithTurnedOff(watchOff, "mvcc.enabled")

	for _, tt := range []struct {
		name    string
		profile Capabilities
		off     map[string]bool
	}{
		{"unmarked", base, nil},
		{"one key", watchOff, map[string]bool{"watch.enabled": true}},
		{"two keys", bothOff, map[string]bool{"watch.enabled": true, "lease.enabled": true}},
		{"a second mark on the same profile", otherOff, map[string]bool{"watch.enabled": true, "mvcc.enabled": true}},
	} {
		for _, key := range []string{"mvcc.enabled", "watch.enabled", "lease.enabled"} {
			if got := TurnedOff(tt.profile, key); got != tt.off[key] {
				t.Errorf("%s: TurnedOff(%s) = %v, want %v", tt.name, key, got, tt.off[key])
			}
		}
	}

	Seal(bothOff)
	if !TurnedOff(Get(), "lease.enabled") {
		t.Error("the sealed profile lost its mark")
	}
}

// TestTurnedOff_AFalseFlagIsNoMark: a service the state machine does not serve
// reports false and is not an operator's refusal.
func TestTurnedOff_AFalseFlagIsNoMark(t *testing.T) {
	if TurnedOff(Capabilities{MVCC: false}, "mvcc.enabled") {
		t.Error("a false flag must not read as a config key set to false")
	}
}
