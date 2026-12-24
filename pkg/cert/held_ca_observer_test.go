// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cert

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"sync"
	"testing"
)

// TestWithHeldCAObserver_HandsOverTheSigningCABeforeTheAnswer proves the
// observer receives, before IssueClientCert returns, the very CA the issued
// certificate chains to -- what lets a client trust pool admit a tenant's
// first admin without reading the CA back -- and receives it again at the
// next issuance, so a pool that could not take it the first time is offered
// it once more.
func TestWithHeldCAObserver_HandsOverTheSigningCABeforeTheAnswer(t *testing.T) {
	var mu sync.Mutex
	var held []*x509.Certificate
	p, _, _ := initializeProvider(t, WithHeldCAObserver(func(c *x509.Certificate) {
		mu.Lock()
		held = append(held, c)
		mu.Unlock()
	}))
	ctx := context.Background()

	mu.Lock()
	held = nil
	mu.Unlock()
	bundle, err := generateForTest(ctx, p, &testRequest{Username: "alice", TenantID: "acme"})
	if err != nil {
		t.Fatalf("first issuance for acme: %v", err)
	}
	block, _ := pem.Decode(bundle.CertPEM)
	if block == nil {
		t.Fatal("issued certificate is not PEM")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse issued certificate: %v", err)
	}

	mu.Lock()
	got := append([]*x509.Certificate(nil), held...)
	mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("observer received %d CAs for acme's first issuance, want 1", len(got))
	}
	roots := x509.NewCertPool()
	roots.AddCert(got[0])
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatalf("the issued certificate does not chain to the CA the observer received: %v", err)
	}

	if _, err := generateForTest(ctx, p, &testRequest{Username: "bob", TenantID: "acme"}); err != nil {
		t.Fatalf("second issuance for acme: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(held) != 2 || !held[1].Equal(got[0]) {
		t.Fatalf("second issuance under the same CA: observer saw %d CAs, want acme's CA again", len(held))
	}
}

// TestWithHeldCAObserver_HandsOverOnlyKeyBTenantCAs pins why the pool may
// admit what the observer receives as a Key B tenant CA (clienttrust.Pool.
// Admit): every CA it is handed -- at Initialize and at each issuance -- is
// one CACertPEMs returns, the set a full rebuild registers as Key B. No
// system or cluster CA outside that set reaches it.
func TestWithHeldCAObserver_HandsOverOnlyKeyBTenantCAs(t *testing.T) {
	var mu sync.Mutex
	var held []*x509.Certificate
	p, _, _ := initializeProvider(t, WithHeldCAObserver(func(c *x509.Certificate) {
		mu.Lock()
		held = append(held, c)
		mu.Unlock()
	}))
	ctx := context.Background()
	for _, tenantID := range []string{"acme", "globex"} {
		if _, err := generateForTest(ctx, p, &testRequest{Username: "alice", TenantID: tenantID}); err != nil {
			t.Fatalf("issuance for %s: %v", tenantID, err)
		}
	}
	pems, err := p.CACertPEMs(ctx)
	if err != nil {
		t.Fatalf("CACertPEMs: %v", err)
	}
	var keyB []*x509.Certificate
	for _, data := range pems {
		for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
			c, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				t.Fatalf("parse CACertPEMs certificate: %v", err)
			}
			keyB = append(keyB, c)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(held) == 0 {
		t.Fatal("the observer received no CA")
	}
	for _, c := range held {
		found := false
		for _, k := range keyB {
			if k.Equal(c) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("the observer received %q, which CACertPEMs does not return as a Key B CA", c.Subject)
		}
	}
}
