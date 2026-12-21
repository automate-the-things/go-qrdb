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

package boundediter

import "testing"

// marker is embedded under an unexported alias, as a backend's store does.
type marker = Marker

type store struct {
	marker
	n int
}

// TestMarked: a type that embeds Marker under an unexported alias is marked;
// any other value is not.
func TestMarked(t *testing.T) {
	if !Marked(&store{}) || !Marked(store{}) {
		t.Error("a store embedding Marker is not marked")
	}
	for _, v := range []any{nil, 1, struct{ n int }{}} {
		if Marked(v) {
			t.Errorf("%#v is marked", v)
		}
	}
}
