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

package pinfile

import "testing"

// TestRead_ReturnsTheReadError reads /proc/self/mem: a regular file, mode
// 0600 and the caller's own, whose read at offset 0 fails (EIO on Linux).
func TestRead_ReturnsTheReadError(t *testing.T) {
	const mem = "/proc/self/mem"
	got, err := Read(mem, 16)
	if err == nil {
		t.Fatalf("Read(%s) = %q, nil; want the read error", mem, got)
	}
	if got != nil {
		t.Fatalf("Read(%s) returned %q beside its error", mem, got)
	}
}
