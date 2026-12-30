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

package volume

import "testing"

func TestState_String_KnownStates(t *testing.T) {
	cases := []struct {
		state State
		want  string
	}{
		{StateReady, "ready"},
		{StateLocked, "locked"},
		{StateUnavailable, "unavailable"},
	}
	for _, c := range cases {
		t.Run(c.want, func(t *testing.T) {
			if got := c.state.String(); got != c.want {
				t.Fatalf("State(%d).String() = %q, want %q", c.state, got, c.want)
			}
		})
	}
}

func TestState_String_Unknown(t *testing.T) {
	if got := State(99).String(); got != "unknown" {
		t.Fatalf("State(99).String() = %q, want %q", got, "unknown")
	}
}
