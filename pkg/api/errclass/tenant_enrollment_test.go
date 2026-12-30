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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
)

// A refused read or change of a tenant's enrollment settings has one class on
// every transport, also inside the package's *Error.
func TestClassify_TenantEnrollment(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want Class
	}{
		{enrollpolicy.ErrInvalidTenantID, InvalidArgument},
		{enrollpolicy.ErrNoSetting, InvalidArgument},
		{&enrollpolicy.EnrollmentContendedError{TenantID: "acme"}, Aborted},
	} {
		for _, err := range []error{tc.err, &enrollpolicy.Error{Op: "set", TenantID: "acme", Err: tc.err}} {
			if got := Classify(err); got != tc.want {
				t.Errorf("Classify(%T %v) = %v, want %v", err, err, got, tc.want)
			}
		}
	}
}
