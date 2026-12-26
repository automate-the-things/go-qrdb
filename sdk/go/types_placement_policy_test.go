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

package sdk

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// A consumer signs, verifies and parses a tenant's placement policy through
// the sdk alone: the re-exports are the policy package's own.
func TestPlacementPolicy_SignVerifyParseThroughTheSDK(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	thumb, err := user.PublicKeySPKIThumbprint(key.Public())
	if err != nil {
		t.Fatalf("PublicKeySPKIThumbprint: %v", err)
	}
	now := time.Now()
	p, err := SignPlacementPolicy(key, PlacementPolicy{
		Tenant:   "acme",
		Epoch:    1,
		IssuedAt: now.Unix(),
		Nodes:    []string{"node-a", "node-b", "node-c"},
	})
	if err != nil {
		t.Fatalf("SignPlacementPolicy: %v", err)
	}
	if alg, ok := PlacementPolicyAlgorithmFor(key.Public()); !ok || alg != PlacementPolicyECDSASHA256 {
		t.Fatalf("PlacementPolicyAlgorithmFor = %q, %v, want %q", alg, ok, PlacementPolicyECDSASHA256)
	}
	if p.Algorithm != PlacementPolicyECDSASHA256 {
		t.Fatalf("Algorithm = %q, want %q", p.Algorithm, PlacementPolicyECDSASHA256)
	}
	trust := PlacementPolicyTrust{
		Anchors:    PlacementPolicyAnchors{FirstAdmin: thumb, At: now},
		Algorithms: DefaultPlacementPolicyAlgorithms(),
	}
	if err := VerifyPlacementPolicy(p, trust); err != nil {
		t.Fatalf("VerifyPlacementPolicy: %v", err)
	}

	raw, err := p.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	parsed, err := ParsePlacementPolicy(raw)
	if err != nil {
		t.Fatalf("ParsePlacementPolicy: %v", err)
	}
	if err := VerifyPlacementPolicy(parsed, trust); err != nil {
		t.Fatalf("VerifyPlacementPolicy(parsed): %v", err)
	}

	// A detached signature completes the same policy.
	prepared, err := PlacementPolicyForSigner(PlacementPolicy{Tenant: "acme", Epoch: 1, IssuedAt: now.Unix(), Nodes: p.Nodes}, key.Public())
	if err != nil {
		t.Fatalf("PlacementPolicyForSigner: %v", err)
	}
	if _, err := AttachPlacementPolicySignature(prepared, []byte("not a signature")); err == nil {
		t.Fatal("AttachPlacementPolicySignature accepted a bad signature")
	}

	narrowed := trust
	narrowed.Algorithms = []PlacementPolicyAlgorithm{PlacementPolicyEd25519}
	var refused *PlacementPolicyError
	if err := VerifyPlacementPolicy(p, narrowed); !errors.As(err, &refused) || refused.Reason != PlacementPolicyReasonAlgorithmRefused {
		t.Fatalf("VerifyPlacementPolicy(narrowed) = %v, want %q", err, PlacementPolicyReasonAlgorithmRefused)
	}
}
