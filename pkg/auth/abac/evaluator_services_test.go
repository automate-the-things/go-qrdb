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


package abac_test

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
)

// A caller that builds its own evaluator gives it the records: an allow names
// the service only then.
func TestNewPolicyEvaluatorResolvesServices(t *testing.T) {
	for name, tc := range map[string]struct {
		services []abac.ServiceResolver
		want     bool
	}{
		"no resolver":        {nil, false},
		"nil resolver":       {[]abac.ServiceResolver{nil}, false},
		"resolver":           {[]abac.ServiceResolver{activeService{}}, true},
		"resolver, then nil": {[]abac.ServiceResolver{activeService{}, nil}, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := abac.NewPolicyEvaluator(tc.services...)
			if err := e.AddPolicies(&abac.Policy{
				APIVersion: "abac.quicbaas.io/v1",
				Kind:       "Policy",
				Metadata:   abac.PolicyMetadata{Name: "p", Tenant: "acme"},
				Spec: abac.PolicySpec{
					Subjects: abac.SubjectSelector{Services: []string{"billing"}},
					Rules:    []abac.Rule{{Name: "r", Effect: abac.EffectAllow, Actions: []string{"read"}, Resources: []string{"kv"}}},
				},
			}); err != nil {
				t.Fatal(err)
			}
			got, err := e.Evaluate(context.Background(), &abac.CheckRequest{
				Subject:  abac.Subject{ID: auth.ServicePrincipalSubjectPrefix + "billing", TenantID: "acme"},
				Action:   "read",
				Resource: abac.string{Type: "kv"},
			})
			if err != nil || got.Allowed != tc.want {
				t.Fatalf("Evaluate = %+v, %v, want allowed %v", got, err, tc.want)
			}
		})
	}
}
