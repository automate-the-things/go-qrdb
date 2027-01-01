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

// Package policycap tells from a server's reply whether it supports the ABAC
// policy quota and policy paging. A server without them ignores the fields a
// client sends and still succeeds, so the reply is the only capability
// signal. Every network transport checks it here. It is internal: only the
// transport implementations may import it.
package policycap

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// QuotaApplied returns a *transport.CapabilityUnsupportedError when want sets
// max_abac_policies and got, the quotas the server answered the update with,
// does not carry it.
func QuotaApplied(want transport.TenantQuotas, got *transport.TenantQuotas) error {
	if want.MaxABACPolicies == 0 || (got != nil && got.MaxABACPolicies == want.MaxABACPolicies) {
		return nil
	}
	return &transport.CapabilityUnsupportedError{
		Message: "server ignored max_abac_policies " + strconv.FormatInt(want.MaxABACPolicies, 10) +
			": it has no ABAC policy quota, and the rest of the update may have applied; upgrade the server",
	}
}

// PageServed returns a *transport.CapabilityUnsupportedError when page lists
// policies but counts none: a server that pages reports the tenant's total on
// every page, and one that does not answers with the whole list and no total.
func PageServed(page *transport.ABACPolicyListResponse) error {
	if len(page.Policies) == 0 || page.Total != 0 {
		return nil
	}
	return &transport.CapabilityUnsupportedError{
		Message: "server answered with an unpaged ABAC policy list: it has no policy paging; upgrade the server",
	}
}
