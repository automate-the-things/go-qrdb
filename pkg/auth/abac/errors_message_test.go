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

package abac

import (
	"errors"
	"testing"
)

// TestInvalidPolicyMessages: a refused policy's error names the policy, the rule
// or the attribute at fault, and keeps the cause.
func TestInvalidPolicyMessages(t *testing.T) {
	cause := errors.New("bad pattern")
	const prefix = "qrdb/auth/abac: invalid "
	tests := []struct {
		err   error
		want  string
		cause error
	}{
		{&InvalidPolicyError{Reason: "no name"}, prefix + "policy: no name", nil},
		{&InvalidPolicyError{Name: "p", Reason: "rule", Err: cause}, prefix + `policy "p": rule: bad pattern`, cause},
		{&InvalidRuleError{Reason: "no name"}, prefix + "rule: no name", nil},
		{&InvalidRuleError{Rule: "r", Reason: "no effect"}, prefix + `rule "r": no effect`, nil},
		{&AttributeMatcherError{Key: "k", Err: cause}, prefix + `attribute matcher for key "k": bad pattern`, cause},
	}
	for _, tt := range tests {
		if got := tt.err.Error(); got != tt.want {
			t.Errorf("Error() = %q, want %q", got, tt.want)
		}
		if got := errors.Unwrap(tt.err); got != tt.cause {
			t.Errorf("%q unwraps to %v, want %v", tt.want, got, tt.cause)
		}
	}
}
