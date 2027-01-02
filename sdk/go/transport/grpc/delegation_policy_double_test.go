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

package grpc

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The standing delegation policy operations (#1186): Put validates and
// echoes the policy, List reports one, and MintDelegation, which no
// transport serves, refuses as not configured.

func (*fakeCertEnrollmentServicer) PutDelegationPolicy(_ context.Context, req *service.DelegationPolicyRequest) (*delegation.Policy, error) {
	p := delegation.Policy{Tenant: req.TenantID, Principal: req.Principal, Scope: req.Scope, TTL: req.TTL}
	if err := p.Validate(); err != nil {
		return nil, &service.DelegationRequestError{Field: "policy", Reason: err.Error()}
	}
	return &p, nil
}

func (*fakeCertEnrollmentServicer) ListDelegationPolicies(_ context.Context, tenantID string) ([]delegation.Policy, error) {
	return []delegation.Policy{{Tenant: tenantID, Principal: "billing", Scope: []string{"kv:get"}}}, nil
}

// DeleteDelegationPolicy holds the one policy ListDelegationPolicies
// reports, for "billing"; any other principal has none.
func (*fakeCertEnrollmentServicer) DeleteDelegationPolicy(_ context.Context, _, principal string) error {
	if principal != "billing" {
		return &service.DelegationRequestError{Field: "principal", Reason: "no delegation policy"}
	}
	return nil
}

func (*fakeCertEnrollmentServicer) MintDelegation(context.Context, *service.MintDelegationRequest) (*service.IssuedDelegation, error) {
	return nil, &service.CertEnrollmentNotConfiguredError{Capability: "delegation policies"}
}
