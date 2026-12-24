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

package grpc

import "testing"

// TestStartupRefusals_Render pins the operator-facing text of the refusals
// Start and the ceremony path raise. No build constraint: every tag set the
// package builds under carries these types.
func TestStartupRefusals_Render(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&CeremonyCANotConfiguredError{}, "grpc: ceremony CA is not configured"},
		{&TLSNotConfiguredError{}, "grpc: no TLS configured; the gRPC transport is TLS-only, call WithTLS with a TLS 1.3+ config"},
		{&ServiceNotConfiguredError{Service: "sql", Hint: "requires mode: raft"}, "grpc: sql service is not configured: requires mode: raft"},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%T.Error() = %q, want %q", tc.err, got, tc.want)
		}
	}
}
