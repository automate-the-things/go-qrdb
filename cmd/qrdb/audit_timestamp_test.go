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

package main

import (
	"strings"
	"testing"
)

// suffixedTimestamps are Internet Extended Date/Time Format strings: an RFC 3339
// timestamp with the suffix RFC 9557 section 4.1 adds. No qrdb input takes the
// format, and a suffix that was dropped instead of refused would lose a tag the
// writer marked critical with "!", which section 3.3 forbids.
var suffixedTimestamps = []string{
	"2026-01-01T00:00:00Z[Europe/Paris]",
	"2026-01-01T00:00:00+01:00[+01:00]",
	"2026-01-01T00:00:00Z[u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!Europe/Paris][_foo=bar]",
}

func TestParseAuditTime_RefusesASuffix(t *testing.T) {
	for _, value := range suffixedTimestamps {
		if got, err := parseAuditTime("--from", value); err == nil {
			t.Errorf("parseAuditTime(%s) = %v, want an error", value, got)
		}
		plain, _, _ := strings.Cut(value, "[")
		if _, err := parseAuditTime("--from", plain); err != nil {
			t.Errorf("parseAuditTime(%s): %v", plain, err)
		}
	}
}
