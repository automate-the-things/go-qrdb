// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package guardvalue

import "testing"

func TestHolds(t *testing.T) {
	cases := []struct {
		name              string
		expected, current []byte
		want              bool
	}{
		{"absent wanted, absent", nil, nil, true},
		{"absent wanted, present", nil, []byte("v"), false},
		{"absent wanted, present and empty", nil, []byte{}, false},
		{"empty wanted, absent", []byte{}, nil, false},
		{"empty wanted, empty", []byte{}, []byte{}, true},
		{"value wanted, absent", []byte("v"), nil, false},
		{"value wanted, equal", []byte("v"), []byte("v"), true},
		{"value wanted, different", []byte("v"), []byte("w"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Holds(c.expected, c.current); got != c.want {
				t.Errorf("Holds(%q, %q) = %v, want %v", c.expected, c.current, got, c.want)
			}
		})
	}
}
