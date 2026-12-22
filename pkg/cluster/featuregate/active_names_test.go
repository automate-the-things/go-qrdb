// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
