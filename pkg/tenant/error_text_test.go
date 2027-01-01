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

package tenant

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Each typed error's whole text, and the cause those that wrap expose.
func TestTenantErrors_Messages(t *testing.T) {
	cause := errors.New("underlying")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&PlatformOperatorRequiredError{IdentityTenantID: "acme", Op: "create a tenant"}, "tenant: caller in tenant acme is not the platform operator and cannot create a tenant"},
		{&VolumePoolReserveError{TenantID: "acme", Pool: "fast", Err: cause}, "tenant: could not reserve volume pool fast for tenant acme: underlying"},
		{&RosterRequiresShamirError{Strategy: "passphrase"}, "tenant: an inline officer roster requires --strategy shamir, got passphrase"},
		{&InvalidFactorPolicyError{Policy: "bogus"}, "tenant: invalid factor policy: bogus"},
		{&TenantDeletedError{TenantID: "acme"}, "tenant: id acme was deleted and cannot be reused"},
		{&TenantDeletedError{TenantID: "acme", DeletedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}, "tenant: id acme was deleted at 2026-01-02T03:04:05Z and cannot be reused"},
		{&TenantUndoPendingError{TenantID: "acme"}, "tenant: id acme was undone and is not yet released; retry"},
		{&TenantUndoPendingError{TenantID: "acme", Pending: []string{"n1", "n2"}}, "tenant: id acme was undone and awaits cleanup by n1, n2; retry"},
		{&KeyspaceReclaimError{TenantID: "acme", Err: cause}, "tenant: keyspace reclaim for acme: underlying"},
		{&DatabaseListError{TenantID: "acme", Err: cause}, "tenant: list databases for acme: underlying"},
		{&IsolationPolicyChangeError{From: "strict", To: "standard"}, "tenant: isolation policy cannot move from strict to standard (tighten only)"},
		{&InvalidIsolationPolicyError{Value: "loose"}, `tenant: invalid isolation policy "loose"`},
	} {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%T.Error() = %q, want %q", tc.err, got, tc.want)
		}
	}
	for _, err := range []error{
		&VolumePoolReserveError{Err: cause},
		&KeyspaceReclaimError{Err: cause},
		&DatabaseListError{Err: cause},
	} {
		if !errors.Is(err, cause) {
			t.Errorf("errors.Is(%T, cause) = false; the cause is not unwrapped", err)
		}
	}
}

// TestErrorText pins that each refusal names what an operator needs to act
// on: the tenant, the value refused and, where one exists, the cause.
func TestErrorText(t *testing.T) {
	cause := errors.New("store offline")
	for name, tc := range map[string]struct {
		err  error
		want []string
	}{
		"platform operator": {&PlatformOperatorRequiredError{IdentityTenantID: "acme", Op: "set quotas"}, []string{"acme", "set quotas", "platform operator"}},
		"volume pool":       {&VolumePoolReserveError{TenantID: "acme", Pool: "fast", Err: cause}, []string{"acme", "fast", "store offline"}},
		"roster":            {&RosterRequiresShamirError{Strategy: "passphrase"}, []string{"shamir", "passphrase"}},
		"factor policy":     {&InvalidFactorPolicyError{Policy: "any-two"}, []string{"any-two"}},
		"deleted, no time":  {&TenantDeletedError{TenantID: "acme"}, []string{"acme", "cannot be reused"}},
		"keyspace reclaim":  {&KeyspaceReclaimError{TenantID: "acme", Err: cause}, []string{"acme", "store offline"}},
		"database list":     {&DatabaseListError{TenantID: "acme", Err: cause}, []string{"acme", "store offline"}},
		"isolation change":  {&IsolationPolicyChangeError{From: "strict", To: "operator-access"}, []string{"strict", "operator-access", "tighten only"}},
		"isolation invalid": {&InvalidIsolationPolicyError{Value: "loose"}, []string{`"loose"`}},
	} {
		t.Run(name, func(t *testing.T) {
			msg := tc.err.Error()
			if !strings.HasPrefix(msg, "tenant: ") {
				t.Errorf("Error() = %q, want the tenant: prefix", msg)
			}
			for _, w := range tc.want {
				if !strings.Contains(msg, w) {
					t.Errorf("Error() = %q, want it to name %q", msg, w)
				}
			}
		})
	}
}
