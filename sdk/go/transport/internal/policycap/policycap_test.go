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

package policycap

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// wantUnsupported checks that err is a *transport.CapabilityUnsupportedError
// whose message names the missing capability, or nil when names is empty.
func wantUnsupported(t *testing.T, err error, names string) {
	t.Helper()
	if names == "" {
		if err != nil {
			t.Fatalf("got %v, want no error", err)
		}
		return
	}
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("got %v, want a *transport.CapabilityUnsupportedError", err)
	}
	if !strings.Contains(unsupported.Message, names) {
		t.Fatalf("message %q does not name %q", unsupported.Message, names)
	}
}

func TestQuotaApplied(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  int64
		got   *transport.TenantQuotas
		names string
	}{
		{"not asked for, no reply", 0, nil, ""},
		{"not asked for, another value in the reply", 0, &transport.TenantQuotas{MaxABACPolicies: 9}, ""},
		{"applied", 7, &transport.TenantQuotas{MaxABACPolicies: 7}, ""},
		{"no limit applied", -1, &transport.TenantQuotas{MaxABACPolicies: -1}, ""},
		{"no reply", 7, nil, "max_abac_policies 7"},
		{"missing in the reply", 7, &transport.TenantQuotas{MaxDatabases: 7}, "max_abac_policies 7"},
		{"another value in the reply", -1, &transport.TenantQuotas{MaxABACPolicies: 7}, "max_abac_policies -1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantUnsupported(t, QuotaApplied(transport.TenantQuotas{MaxABACPolicies: tc.want}, tc.got), tc.names)
		})
	}
}

func TestPageServed(t *testing.T) {
	policies := make([]*abac.Policy, 1)
	for _, tc := range []struct {
		name  string
		page  *transport.ABACPolicyListResponse
		names string
	}{
		{"no policies", &transport.ABACPolicyListResponse{}, ""},
		{"a page with its total", &transport.ABACPolicyListResponse{Policies: policies, Total: 3}, ""},
		{"policies without a total", &transport.ABACPolicyListResponse{Policies: policies}, "no policy paging"},
	} {
		t.Run(tc.name, func(t *testing.T) { wantUnsupported(t, PageServed(tc.page), tc.names) })
	}
}
