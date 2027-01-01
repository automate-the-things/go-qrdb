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

package featuregate

import (
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// TestActiveNames pins the capability report's activeFeatures: only the
// features the host enables, in Supported order, never nil; every supported
// feature for a host that gates nothing.
func TestActiveNames(t *testing.T) {
	if got, want := ActiveNames(nil), SupportedNames(); !slices.Equal(got, want) {
		t.Fatalf("ActiveNames(nil) = %v, want %v", got, want)
	}
	got := ActiveNames(func(f feature.Feature) bool { return f == PendingUserTTL || f == GuardedWrites })
	if want := []string{string(GuardedWrites), string(PendingUserTTL)}; !slices.Equal(got, want) {
		t.Fatalf("ActiveNames(two) = %v, want %v", got, want)
	}
	none := ActiveNames(func(feature.Feature) bool { return false })
	if none == nil || len(none) != 0 {
		t.Fatalf("ActiveNames(none) = %#v, want empty and non-nil", none)
	}
}
