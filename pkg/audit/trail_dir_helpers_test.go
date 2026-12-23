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

package audit

import (
	"path/filepath"
	"testing"
)

// testTrailDir opens the directory holding path as a trail directory, closed
// when the test ends: the confinement a logger of path's trail reads it in.
func testTrailDir(tb testing.TB, path string) *trailDir {
	tb.Helper()
	d, err := openTrailDir(filepath.Dir(path))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = d.close() })
	return d
}
