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

package compactionconv

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestNilStaysNil(t *testing.T) {
	if ToProto(nil) != nil || FromProto(nil) != nil {
		t.Fatal("nil did not stay nil")
	}
}

func TestRoundTrip(t *testing.T) {
	for _, c := range []transport.DatabaseCompactionConfig{
		{Mode: "revision", RetainRevisions: 9},
		{Mode: "period", RetainPeriod: "24h"},
	} {
		if got := FromProto(ToProto(&c)); *got != c {
			t.Fatalf("round trip of %+v = %+v", c, *got)
		}
	}
}
