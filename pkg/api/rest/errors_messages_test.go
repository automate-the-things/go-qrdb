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

package rest

import (
	"strings"
	"testing"
)

func TestErrorMessages_NameTheirCause(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&ListenerHostMismatchError{TCPHost: "10.0.0.1", UDPHost: "0.0.0.0"}, []string{"0.0.0.0", "10.0.0.1"}},
		{&TLSNotConfiguredError{}, []string{"TLS-only", "WithTLS"}},
		{&CABootstrapConflictError{}, []string{"/v1/ca/bootstrap", "exactly one"}},
		{&ClusterJoinMissingTokenError{}, []string{"rest: "}},
	} {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q, want it to contain %q", tc.err, msg, w)
			}
		}
	}
}
