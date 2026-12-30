// Copyright (c) 2025 Automate The Things, LLC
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

package barrierkeywire

import "testing"

func TestMetadataRoundTrip(t *testing.T) {
	const barrier = "tenant/acme"
	md := Metadata(barrier)
	if got := Barrier(md); got != barrier {
		t.Fatalf("Barrier(Metadata(%q)) = %q", barrier, got)
	}
	if len(md) != 1 {
		t.Fatalf("Metadata(%q) = %v; want the barrier alone", barrier, md)
	}
}

func TestBarrierMissingKey(t *testing.T) {
	if got := Barrier(nil); got != "" {
		t.Fatalf("Barrier(nil) = %q; want empty", got)
	}
}
