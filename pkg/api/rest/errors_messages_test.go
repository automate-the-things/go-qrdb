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
