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

package placementpolicy

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// Epoch 1 is the pending first admin's: its key, and no other, creates the
// tenant's policy.
func TestVerify_FirstAdminSignsEpochOne(t *testing.T) {
	admin, other := newKey(t), newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)

	p := signed(t, admin, unsigned(1))
	if err := Verify(p, tr); err != nil {
		t.Fatalf("Verify(first admin): %v", err)
	}
	requireReason(t, Verify(signed(t, other, unsigned(1)), tr), barrierinit.ReasonWrongSigner)
	requireReason(t, Verify(p, trust("", nil, nil)), barrierinit.ReasonNoAnchor)

	// A first-admin key with a certificate of the tenant's own CA is still
	// not an epoch-1 signer: a certified epoch 1 is the platform's.
	ca := newCA(t, "acme CA")
	requireReason(t, Verify(certified(t, admin, ca.issue(t, admin.Public()), unsigned(1)), trust(thumbprint(t, admin.Public()), ca.pool, nil)),
		barrierinit.ReasonNoAnchor)

	// Tampering with what the admin signed breaks the signature.
	tampered := p
	tampered.Nodes = []string{"node-a", "node-b", "node-evil"}
	requireReason(t, Verify(tampered, tr), barrierinit.ReasonBadSignature)

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, other, unsigned(1, "node-evil")), tr); err == nil {
		t.Fatal("Claim by another key succeeded")
	}
	if _, found, err := book.Current(ctx, "acme"); err != nil || found {
		t.Fatalf("Current after refused claim = found %v, %v; want none", found, err)
	}
	if err := book.Claim(ctx, p, tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	// A retry signed again is the same claim.
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err != nil {
		t.Fatalf("Claim retry: %v", err)
	}
	var exists *PolicyExistsError
	if err := book.Claim(ctx, signed(t, admin, unsigned(1, "node-z")), tr); !errors.As(err, &exists) {
		t.Fatalf("second Claim = %v, want *PolicyExistsError", err)
	}
	got, found, err := book.Current(ctx, "acme")
	if err != nil || !found || !bytes.Equal(got.Message(), p.Message()) {
		t.Fatalf("Current = %+v, %v, %v; want the claimed policy", got, found, err)
	}
}

// A later epoch is signed under a certificate of the tenant's own CA: neither
// the first admin's bare key nor another CA's certificate replaces the policy.
func TestVerify_LaterEpochNeedsTenantCA(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	tenantCA, otherCA := newCA(t, "acme CA"), newCA(t, "other CA")
	tr := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)

	next := certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(2, "node-d"))
	if err := Verify(next, tr); err != nil {
		t.Fatalf("Verify(tenant CA): %v", err)
	}
	requireReason(t, Verify(signed(t, admin, unsigned(2, "node-d")), tr), barrierinit.ReasonUntrustedCertificate)
	requireReason(t, Verify(certified(t, holder, otherCA.issue(t, holder.Public()), unsigned(2, "node-d")), tr),
		barrierinit.ReasonUntrustedCertificate)
	requireReason(t, Verify(next, trust(thumbprint(t, admin.Public()), nil, nil)), barrierinit.ReasonNoAnchor)
	// A certificate for one key does not let another key sign.
	requireReason(t, Verify(certified(t, admin, tenantCA.issue(t, holder.Public()), unsigned(2, "node-d")), tr),
		barrierinit.ReasonWrongSigner)

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if err := book.Advance(ctx, certified(t, holder, otherCA.issue(t, holder.Public()), unsigned(2, "node-evil")), tr); err == nil {
		t.Fatal("Advance under another CA succeeded")
	}
	if cur, _, _ := book.Current(ctx, "acme"); cur.Epoch != 1 {
		t.Fatalf("Current epoch after refused advance = %d, want 1", cur.Epoch)
	}
	if err := book.Advance(ctx, next, tr); err != nil {
		t.Fatalf("Advance: %v", err)
	}
	if cur, _, _ := book.Current(ctx, "acme"); cur.Epoch != 2 || cur.Nodes[0] != "node-d" {
		t.Fatalf("Current = %+v, want epoch 2", cur)
	}
}

// The platform signs a tenant's policy only for a tenant that chose platform
// custody: its node certificate verifies against the cluster CA only when the
// anchors carry it.
func TestVerify_PlatformSignsOnlyPlatformCustody(t *testing.T) {
	admin, node := newKey(t), newKey(t)
	tenantCA, clusterCA := newCA(t, "acme CA"), newCA(t, "cluster CA")
	nodeCert := clusterCA.issue(t, node.Public())

	custody := trust(thumbprint(t, admin.Public()), tenantCA.pool, clusterCA.pool)
	owner := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)

	first := certified(t, node, nodeCert, unsigned(1))
	if err := Verify(first, custody); err != nil {
		t.Fatalf("Verify(platform epoch 1, platform custody): %v", err)
	}
	requireReason(t, Verify(first, owner), barrierinit.ReasonNoAnchor)

	later := certified(t, node, nodeCert, unsigned(2, "node-d"))
	if err := Verify(later, custody); err != nil {
		t.Fatalf("Verify(platform epoch 2, platform custody): %v", err)
	}
	requireReason(t, Verify(later, owner), barrierinit.ReasonUntrustedCertificate)

	// The cluster CA never stands in for the tenant's at epoch 1 either: a
	// tenant CA certificate is refused there even under platform custody.
	holder := newKey(t)
	requireReason(t, Verify(certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(1)), custody),
		barrierinit.ReasonUntrustedCertificate)

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, first, owner); err == nil {
		t.Fatal("platform Claim for an owner-custody tenant succeeded")
	}
	if err := book.Claim(ctx, first, custody); err != nil {
		t.Fatalf("platform Claim under platform custody: %v", err)
	}
}

// An algorithm outside the cluster's allowed list is refused before the
// signature is looked at.
func TestVerify_AlgorithmOutsidePolicyRefused(t *testing.T) {
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tr := trust(thumbprint(t, edKey.Public()), nil, nil)
	p := signed(t, edKey, unsigned(1))
	if p.Algorithm != AlgorithmEd25519 {
		t.Fatalf("Sign named %q, want %q", p.Algorithm, AlgorithmEd25519)
	}
	if err := Verify(p, tr); err != nil {
		t.Fatalf("Verify(allowed): %v", err)
	}

	narrow := tr
	narrow.Algorithms = []Algorithm{AlgorithmECDSASHA256}
	requireReason(t, Verify(p, narrow), ReasonAlgorithmRefused)
	none := tr
	none.Algorithms = nil
	requireReason(t, Verify(p, none), ReasonAlgorithmRefused)

	// The algorithm is judged first: a broken signature under a refused
	// algorithm is reported as the algorithm.
	broken := p
	broken.Signature = bytes.Repeat([]byte{1}, len(p.Signature))
	requireReason(t, Verify(broken, narrow), ReasonAlgorithmRefused)

	book := NewBook(newMemKV(), nil)
	requireReason(t, book.Claim(context.Background(), p, narrow), ReasonAlgorithmRefused)
}

// The algorithm is inside the signed bytes: relabelling a signed policy, to
// an algorithm the cluster allows or not, is refused.
func TestVerify_AlgorithmChangedAfterSigningRefused(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	tr.Algorithms = append(tr.Algorithms, "ecdsa-sha384")
	p := signed(t, admin, unsigned(1))
	if p.Algorithm != AlgorithmECDSASHA256 {
		t.Fatalf("Sign named %q, want %q", p.Algorithm, AlgorithmECDSASHA256)
	}

	for _, alg := range []Algorithm{AlgorithmEd25519, AlgorithmRSAPKCS1v15SHA256, "ecdsa-sha384"} {
		relabelled := p
		relabelled.Algorithm = alg
		if bytes.Equal(relabelled.Message(), p.Message()) {
			t.Fatalf("Message does not cover the algorithm %q", alg)
		}
		requireReason(t, Verify(relabelled, tr), ReasonAlgorithmMismatch)
	}

	// Naming an algorithm the key does not sign with is refused at signing.
	wrong := unsigned(1)
	wrong.Algorithm = AlgorithmEd25519
	if _, err := Sign(admin, wrong); err == nil {
		t.Fatal("Sign under a mismatched algorithm succeeded")
	} else {
		requireReason(t, err, ReasonAlgorithmMismatch)
	}

	// A detached signature completes only the policy it was made over.
	pending, err := ForSigner(unsigned(1), admin.Public())
	if err != nil {
		t.Fatalf("ForSigner: %v", err)
	}
	attached, err := Attach(pending, p.Signature)
	if err != nil {
		t.Fatalf("Attach: %v", err)
	}
	if err := Verify(attached, tr); err != nil {
		t.Fatalf("Verify(attached): %v", err)
	}
	pending.Algorithm = "ecdsa-sha384"
	if _, err := Attach(pending, p.Signature); err == nil {
		t.Fatal("Attach to a relabelled policy succeeded")
	}
}

// TestPolicy_SignedRecordRoundTrips pins that the record the Book stores is
// exactly what was signed: Parse of a signed policy's Marshal gives the same
// signed message, verifies, and re-encodes to the same bytes, for a named set
// and for a selector with spread keys (#2622).
func TestPolicy_SignedRecordRoundTrips(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	selector := unsigned(1)
	selector.Nodes = nil
	selector.Selector = map[string]string{"region": "eu <west> & \u00e9", "tier": "gold"}
	selector.Spread = []string{"zone", "rack"}
	selector.RequireAttestation = true

	for _, p := range []Policy{signed(t, admin, unsigned(1, "node-ä", "node-b")), signed(t, admin, selector)} {
		raw, err := p.Marshal()
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		got, err := Parse(raw)
		if err != nil {
			t.Fatalf("Parse(Marshal): %v", err)
		}
		if !bytes.Equal(got.Message(), p.Message()) || !bytes.Equal(got.Signature, p.Signature) {
			t.Fatalf("Parse(Marshal(p)) = %+v, want %+v", got, p)
		}
		if err := Verify(got, tr); err != nil {
			t.Fatalf("Verify(parsed record): %v", err)
		}
		again, err := got.Marshal()
		if err != nil || !bytes.Equal(again, raw) {
			t.Fatalf("re-Marshal = %q, %v; want %q", again, err, raw)
		}
	}
}

// TestPolicy_InvalidUTF8RefusedBeforeStore pins that a string field holding invalid UTF-8
// -- which the JSON record would replace with U+FFFD, changing the signed
// message on disk -- is refused before signing and before verifying (#2622).
func TestPolicy_InvalidUTF8RefusedBeforeStore(t *testing.T) {
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	bad := "node-\xff"
	cases := map[string]func(*Policy){
		"node":           func(p *Policy) { p.Nodes = []string{bad} },
		"tenant":         func(p *Policy) { p.Tenant = bad },
		"selector key":   func(p *Policy) { p.Nodes, p.Selector = nil, map[string]string{bad: "eu"} },
		"selector value": func(p *Policy) { p.Nodes, p.Selector = nil, map[string]string{"region": bad} },
		"spread":         func(p *Policy) { p.Nodes, p.Selector, p.Spread = nil, map[string]string{"region": "eu"}, []string{bad} },
	}
	for name, mutate := range cases {
		p := unsigned(1)
		mutate(&p)
		if _, err := Sign(admin, p); err == nil {
			t.Fatalf("%s: Sign of invalid UTF-8 succeeded", name)
		} else {
			requireReason(t, err, barrierinit.ReasonMalformed)
		}
		// A signature made over the raw bytes elsewhere is refused too.
		p.Algorithm, p.SignerSPKI = AlgorithmECDSASHA256, signed(t, admin, unsigned(1)).SignerSPKI
		sig, err := mtls.SignNonce(admin, p.Message())
		if err != nil {
			t.Fatalf("SignNonce: %v", err)
		}
		p.Signature = sig
		requireReason(t, Verify(p, tr), barrierinit.ReasonMalformed)
	}
}

// TestBook_OversizedRecordRefused pins that a verified policy whose fields are
// each within their limit but whose encoding exceeds MaxEncodedLength is
// refused before the guarded write, so the Book never stores a record Parse
// rejects (#2622).
func TestBook_OversizedRecordRefused(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	nodes := make([]string, MaxEncodedLength/MaxFieldLength+1)
	for i := range nodes {
		nodes[i] = fmt.Sprintf("%05d", i) + strings.Repeat("n", MaxFieldLength-5)
	}
	p := signed(t, admin, unsigned(1, nodes...))
	if err := Verify(p, tr); err != nil {
		t.Fatalf("Verify(large policy): %v", err)
	}
	_, err := p.Marshal()
	requireReason(t, err, barrierinit.ReasonMalformed)

	book := NewBook(newMemKV(), nil)
	requireReason(t, book.Claim(ctx, p, tr), barrierinit.ReasonMalformed)
	if _, found, err := book.Current(ctx, "acme"); err != nil || found {
		t.Fatalf("Current after oversized claim = found %v, %v; want none", found, err)
	}
}
