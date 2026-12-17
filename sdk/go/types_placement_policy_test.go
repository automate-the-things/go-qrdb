// Copyright 2026 Jeremy Hahn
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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// A consumer signs, encodes, parses and verifies a tenant's placement policy
// through the SDK alone, and matches the server's refusal by its SDK name.
func TestPlacementPolicy_ReexportSignsAndVerifies(t *testing.T) {
	admin, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tp, err := user.PublicKeySPKIThumbprint(admin.Public())
	if err != nil {
		t.Fatalf("PublicKeySPKIThumbprint: %v", err)
	}
	now := time.Now()
	p, err := SignPlacementPolicy(admin, PlacementPolicy{
		Tenant:   "acme",
		Epoch:    1,
		IssuedAt: now.Unix(),
		Nodes:    []string{"node-a", "node-b", "node-c"},
	})
	if err != nil {
		t.Fatalf("SignPlacementPolicy: %v", err)
	}
	if p.Algorithm != PlacementPolicyAlgorithmECDSASHA256 {
		t.Fatalf("Algorithm = %q, want %q", p.Algorithm, PlacementPolicyAlgorithmECDSASHA256)
	}
	raw, err := p.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	parsed, err := ParsePlacementPolicy(raw)
	if err != nil {
		t.Fatalf("ParsePlacementPolicy: %v", err)
	}
	tr := PlacementPolicyTrust{
		Anchors:    barrierinit.Anchors{FirstAdmin: tp, At: now},
		Algorithms: DefaultPlacementPolicyAlgorithms(),
	}
	if err := VerifyPlacementPolicy(parsed, tr); err != nil {
		t.Fatalf("VerifyPlacementPolicy: %v", err)
	}
	tr.Algorithms = nil
	var refused *PlacementPolicyError
	if err := VerifyPlacementPolicy(parsed, tr); !errors.As(err, &refused) || refused.Reason != PlacementPolicyReasonAlgorithmRefused {
		t.Fatalf("VerifyPlacementPolicy(no algorithms) = %v, want %q", err, PlacementPolicyReasonAlgorithmRefused)
	}
}
