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

package epochheader

import "testing"

func TestEpoch(t *testing.T) {
	if epoch, ok := Epoch([]byte{0, 0, 0, 0, 0, 0, 1, 7, 0xff}); !ok || epoch != 263 {
		t.Fatalf("Epoch = (%d, %v), want (263, true)", epoch, ok)
	}
	if _, ok := Epoch([]byte("short")); ok {
		t.Fatal("Epoch read an epoch from 5 bytes")
	}
}
