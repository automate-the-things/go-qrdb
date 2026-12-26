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

package errclass

import "testing"

func TestNumberedSampleError_ErrorAndNumber(t *testing.T) {
	e := &numberedSampleError{number: 1146, msg: "table does not exist"}
	if e.Error() != "table does not exist" {
		t.Fatalf("Error() = %q", e.Error())
	}
	if e.Number() != 1146 {
		t.Fatalf("Number() = %d", e.Number())
	}
}
