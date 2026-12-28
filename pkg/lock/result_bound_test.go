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

package lock

import (
	"strings"
	"testing"
)

func TestResultTooLargeError_NamesBothFigures(t *testing.T) {
	msg := (&ResultTooLargeError{Limit: 100, Read: 123}).Error()
	if !strings.HasPrefix(msg, "lock: ") || !strings.Contains(msg, "100") || !strings.Contains(msg, "123") {
		t.Fatalf("message %q does not name its origin, the limit and the bytes read", msg)
	}
}
