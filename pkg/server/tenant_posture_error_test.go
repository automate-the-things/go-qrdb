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

import (
	"errors"
	"strings"
	"testing"
)

func TestTenantPostureUnknownError_NamesTheTenantAndTheCause(t *testing.T) {
	cause := errors.New("the record does not decode")
	for _, tc := range []struct {
		err  *TenantPostureUnknownError
		want string
	}{
		{&TenantPostureUnknownError{TenantID: "acme"}, "no catalog record names its barrier posture"},
		{&TenantPostureUnknownError{TenantID: "acme", SelfManaged: true}, "self-managed"},
		{&TenantPostureUnknownError{TenantID: "acme", Err: cause}, cause.Error()},
	} {
		msg := tc.err.Error()
		if !strings.Contains(msg, "tenant acme") || !strings.Contains(msg, tc.want) {
			t.Errorf("Error() = %q; want the tenant and %q", msg, tc.want)
		}
		if tc.err.Err != nil && !errors.Is(tc.err, tc.err.Err) {
			t.Errorf("%q does not unwrap to its cause", msg)
		}
	}
}
