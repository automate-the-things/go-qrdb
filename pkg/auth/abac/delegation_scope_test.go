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

package abac_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var errInnerRefused = errors.New("inner refused")

type refusing struct{}

func (refusing) Authorize(context.Context, *auth.Identity, string, string) error {
	return errInnerRefused
}

type activeService struct{}

func (activeService) ResolveService(context.Context, string, string) (abac.ServiceRecord, error) {
	return abac.ServiceRecord{ID: "id-billing", Active: true}, nil
}

// A policy's allow does not reach beyond the scope of a delegation.
func TestAllowStaysInsideTheDelegationScope(t *testing.T) {
	subjects := map[string]abac.SubjectSelector{
		"by service":        {Services: []string{"billing"}},
		"any authenticated": {Authenticated: true},
	}
	for name, selector := range subjects {
		for scope, want := range map[string]error{"kv:read": nil, "kv:write": errInnerRefused} {
			t.Run(name+" scope "+scope, func(t *testing.T) {
				policy := &abac.Policy{
					APIVersion: "abac.quicbaas.io/v1",
					Kind:       "Policy",
					Metadata:   abac.PolicyMetadata{Name: "p", Tenant: "acme"},
					Spec: abac.PolicySpec{
						Subjects: selector,
						Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectAllow, Actions: []string{"read"}, Resources: []string{"kv"}}},
					},
				}
				authz, err := abac.Decorate(refusing{}, abac.WithPolicies([]*abac.Policy{policy}), abac.WithServiceResolver(activeService{}))
				if err != nil {
					t.Fatal(err)
				}
				id := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: "billing", Scope: []string{scope}}).Identity(t)
				if got := authz.Authorize(tenant.WithTenantID(context.Background(), "acme"), id, "kv", "read"); !errors.Is(got, want) {
					t.Fatalf("Authorize = %v, want %v", got, want)
				}
			})
		}
	}
}
