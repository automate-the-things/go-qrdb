// Copyright (c) 2026 Jeremy Hahn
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
