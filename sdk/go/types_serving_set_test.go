// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sdk

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"
)

type sdkAttributes map[string]NodeAttributes

func (a sdkAttributes) NodeAttributes(_ context.Context, nodeID string) (NodeAttributes, error) {
	return a[nodeID], nil
}

type sdkAdmission struct{ refuse string }

func (a sdkAdmission) AdmitNode(_ context.Context, _, nodeID string) error {
	if nodeID == a.refuse {
		return errors.New("appraisal failed")
	}
	return nil
}

// TestServingSet_ReExportedPolicyAndSeams proves a consumer outside the
// module signs, verifies and evaluates a serving policy, and fills both seams,
// through sdk/go alone.
func TestServingSet_ReExportedPolicyAndSeams(t *testing.T) {
	var (
		_ NodeAttributeSource = sdkAttributes{}
		_ NodeAdmission       = sdkAdmission{}
	)
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p, err := SignServingPolicy(key, ServingPolicySchemeEd25519, ServingPolicy{
		TenantID: "acme", Version: 1, Kind: ServingPolicySelector, RequireAttestation: true,
		Selector: []AttributeMatch{{Key: NodeAttributeJurisdiction, Values: []string{"eu"}}},
	})
	if err != nil {
		t.Fatalf("SignServingPolicy: %v", err)
	}
	if err := VerifyServingPolicy(&p, ServingPolicyAnchors{AllowedSchemes: []string{ServingPolicySchemeEd25519}, Signers: [][]byte{p.SignerSPKI}}); err != nil {
		t.Fatalf("VerifyServingPolicy: %v", err)
	}
	var schemeErr *ServingPolicySchemeError
	if err := VerifyServingPolicy(&p, ServingPolicyAnchors{AllowedSchemes: []string{ServingPolicySchemeECDSAP384SHA384}, Signers: [][]byte{p.SignerSPKI}}); !errors.As(err, &schemeErr) {
		t.Fatalf("scheme outside policy: %v", err)
	}

	set := ServingSet{
		Attributes: sdkAttributes{
			"eu1": {Values: map[string]string{NodeAttributeJurisdiction: "eu"}, Attested: true},
			"eu2": {Values: map[string]string{NodeAttributeJurisdiction: "eu"}, Attested: true},
			"us1": {Values: map[string]string{NodeAttributeJurisdiction: "us"}, Attested: true},
		},
		Admission: sdkAdmission{refuse: "eu2"},
	}
	if err := set.Admit(context.Background(), &p, "eu1"); err != nil {
		t.Fatalf("Admit(eu1): %v", err)
	}
	var refused *NodeRefusedError
	for _, node := range []string{"eu2", "us1"} {
		if err := set.Admit(context.Background(), &p, node); !errors.As(err, &refused) || !errors.Is(err, ErrNodeRefused) {
			t.Fatalf("Admit(%s) = %v, want *NodeRefusedError", node, err)
		}
	}
	moves, err := PlanServingSetMoves([]string{"us1"}, []string{"eu1"}, func(n string) bool { return n == "eu1" })
	if err != nil || len(moves) != 1 || moves[0] != (ServingSetMove{Add: "eu1", Remove: "us1"}) {
		t.Fatalf("PlanServingSetMoves = %v, %v", moves, err)
	}
}
