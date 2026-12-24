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

package server

import "testing"

// TestWithVersion_Status asserts WithVersion records the build version the
// REST GET /status reports.
func TestWithVersion_Status(t *testing.T) {
	var o serverOptions
	WithVersion("1.2.3-test")(&o)
	if o.version != "1.2.3-test" {
		t.Fatalf("serverOptions.version = %q, want %q", o.version, "1.2.3-test")
	}
}
