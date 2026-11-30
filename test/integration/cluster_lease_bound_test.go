// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package integration_test

import (
	"testing"
	"time"
)

// TestLeadsPastStepDownBound checks the lease test's step-down judgement:
// a still-leading answer counts only when its request began past the bound.
func TestLeadsPastStepDownBound(t *testing.T) {
	watch := time.Unix(1_000, 0)
	const bound = 8 * time.Second
	for _, tc := range []struct {
		name     string
		reqStart time.Duration
		want     bool
	}{
		{name: "began before the bound, answered after it", reqStart: 7900 * time.Millisecond, want: false},
		{name: "began at the watch", reqStart: 0, want: false},
		{name: "began at the bound", reqStart: bound, want: true},
		{name: "began after the bound", reqStart: 8100 * time.Millisecond, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := leadsPastStepDownBound(watch, watch.Add(tc.reqStart), bound); got != tc.want {
				t.Errorf("leadsPastStepDownBound(request began %v into the watch, bound %v) = %v; want %v",
					tc.reqStart, bound, got, tc.want)
			}
		})
	}
}
