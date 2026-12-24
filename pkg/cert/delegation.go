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

package cert

import (
	"crypto/x509/pkix"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// delegationExtension checks that req is a well-formed delegation request
// and returns the critical extension its certificate carries: the grant is
// valid, names req.TenantID, is not the system tenant's, and req.Username is
// the subject the authenticator gives the grant's principal. Every refusal
// is decided before the CA key is touched.
func delegationExtension(req *IssueRequest) (pkix.Extension, error) {
	g := req.Delegation
	ext, err := g.Extension()
	if err != nil {
		return pkix.Extension{}, err
	}
	if g.Tenant != req.TenantID {
		return pkix.Extension{}, &ValidationError{Field: "delegation.tenant", Reason: "must be the issuing tenant"}
	}
	if tenantid.IsSystem(g.Tenant) {
		return pkix.Extension{}, &ValidationError{Field: "delegation.tenant", Reason: "the system tenant cannot delegate"}
	}
	if req.Username != auth.ServicePrincipalSubjectPrefix+g.Principal {
		return pkix.Extension{}, &ValidationError{Field: "username", Reason: "must be the delegated principal's subject " + auth.ServicePrincipalSubjectPrefix + g.Principal}
	}
	return ext, nil
}

// delegationTTL is the lifetime a delegation certificate asks for: ttl, or
// delegation.DefaultLifetime when unset, never above delegation.MaxLifetime,
// which every verifier refuses to exceed.
func delegationTTL(ttl time.Duration) time.Duration {
	if ttl == 0 {
		return delegation.DefaultLifetime
	}
	return min(ttl, delegation.MaxLifetime)
}
