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

// TestResolveSealedWindowProbe: the resolver returns the probe the last
// WithSealedWindowProbe installs, nil when none does, and never the
// sealed-window listener's internal probe.
func TestResolveSealedWindowProbe(t *testing.T) {
	first, last := fixedSealedProbe{sealed: true}, fixedSealedProbe{sealed: false}
	if got := ResolveSealedWindowProbe(); got != nil {
		t.Fatalf("no options: probe = %v, want nil", got)
	}
	if got := ResolveSealedWindowProbe(WithVersion("v"), nil); got != nil {
		t.Fatalf("no probe option: probe = %v, want nil", got)
	}
	if got := ResolveSealedWindowProbe(WithSealedWindowProbe(first), WithSealedWindowProbe(last)); got != last {
		t.Fatalf("probe = %v, want the last one installed", got)
	}
	if got := ResolveSealedWindowProbe(withSealedWindowListener(first)); got != nil {
		t.Fatalf("listener probe resolved as an embedder probe: %v", got)
	}
}
