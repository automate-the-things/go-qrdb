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
