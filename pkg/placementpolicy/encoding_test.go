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
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// A string field holding invalid UTF-8 is refused before signing, attaching,
// verifying or storing: the JSON record would replace the byte, so the stored
// policy would no longer be the one whose signature verified (review finding
// #2603).
func TestPolicy_InvalidUTF8Refused(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	const bad = "node-\xff"
	selector := func(p *Policy) { p.Nodes, p.Selector = nil, map[string]string{"zone": "eu-1"} }
	for name, mutate := range map[string]func(p *Policy){
		"tenant":         func(p *Policy) { p.Tenant = "acme\xff" },
		"node":           func(p *Policy) { p.Nodes = []string{"node-a", bad} },
		"selector key":   func(p *Policy) { selector(p); p.Selector = map[string]string{bad: "eu-1"} },
		"selector value": func(p *Policy) { selector(p); p.Selector = map[string]string{"zone": bad} },
		"spread key":     func(p *Policy) { selector(p); p.Spread = []string{"rack", bad} },
	} {
		t.Run(name, func(t *testing.T) {
			p := unsigned(1)
			mutate(&p)
			_, err := Sign(admin, p)
			requireReason(t, err, barrierinit.ReasonMalformed)
			_, err = ForSigner(p, admin.Public())
			requireReason(t, err, barrierinit.ReasonMalformed)

			// Signed by hand, around the checks: Attach, Verify and the Book
			// still refuse it, and nothing is stored.
			p.Algorithm, p.SignerSPKI = AlgorithmECDSASHA256, spkiOf(t, admin.Public())
			sig, err := mtls.SignNonce(admin, p.Message())
			if err != nil {
				t.Fatalf("SignNonce: %v", err)
			}
			_, err = Attach(p, sig)
			requireReason(t, err, barrierinit.ReasonMalformed)
			p.Signature = sig
			requireReason(t, Verify(p, tr), barrierinit.ReasonMalformed)
			kv := newMemKV()
			requireReason(t, NewBook(kv, nil).Claim(ctx, p, tr), barrierinit.ReasonMalformed)
			if len(kv.m) != 0 {
				t.Fatalf("refused Claim stored %d records", len(kv.m))
			}
		})
	}

	t.Run("algorithm", func(t *testing.T) {
		p := signed(t, admin, unsigned(1))
		p.Algorithm = "ecdsa-sha256\xff"
		requireReason(t, Verify(p, tr), barrierinit.ReasonMalformed)
	})
}

// Valid non-ASCII UTF-8 is kept byte for byte: a policy stored and read back
// still verifies.
func TestPolicy_UTF8SurvivesTheRecord(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	p := unsigned(1)
	p.Tenant = "acmé"
	p.Nodes = nil
	p.Selector = map[string]string{"région": "zürich-1"}
	p.Spread = []string{"bâtiment"}
	p = signed(t, admin, p)
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, p, tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	got, found, err := book.Current(ctx, "acmé", tr)
	if err != nil || !found {
		t.Fatalf("Current = %v, %v", found, err)
	}
	if err := Verify(got, tr); err != nil {
		t.Fatalf("Verify(stored): %v", err)
	}
}
