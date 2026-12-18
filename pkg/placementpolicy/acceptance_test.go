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
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// A new policy write needs a signer certificate valid at the trusted
// acceptance time, not only at the issue time the signer chose: an expired
// credential that back-dates its policy authorizes nothing new. A policy
// accepted while its certificate was valid keeps verifying, and reading, after
// the certificate expires.
func TestBook_ExpiredSignerCertificateWritesNothing(t *testing.T) {
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	tr := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	// The signer's certificate (testNow +/- 1h) has expired by now.
	later := tr
	later.At = testNow.Add(2 * time.Hour)

	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	// Issued while the certificate was valid, submitted after it expired.
	backdated := certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(2, "node-d"))
	requireReason(t, book.Advance(ctx, backdated, later), barrierinit.ReasonNotValidAtAcceptance)
	if cur, _, err := book.Current(ctx, "acme", later); err != nil || cur.Epoch != 1 {
		t.Fatalf("Current after refused advance = epoch %d, %v; want epoch 1", cur.Epoch, err)
	}
	// Verify is the historical check of a record already accepted.
	if err := Verify(backdated, later); err != nil {
		t.Fatalf("Verify(at issue time) after expiry: %v", err)
	}

	// Accepted while valid, it still reads after the certificate expires.
	if err := book.Advance(ctx, backdated, tr); err != nil {
		t.Fatalf("Advance while valid: %v", err)
	}
	if cur, found, err := book.Current(ctx, "acme", later); err != nil || !found || cur.Epoch != 2 {
		t.Fatalf("Current after expiry = epoch %d, %v, %v; want epoch 2", cur.Epoch, found, err)
	}
	// A retry of the stored policy after expiry acknowledges the record
	// accepted while the certificate was valid: it writes nothing new.
	if err := book.Advance(ctx, backdated, later); err != nil {
		t.Fatalf("Advance retry of the stored policy after expiry: %v", err)
	}
	// A different policy from the expired signer is a new write, refused.
	next := certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(3, "node-e"))
	requireReason(t, book.Advance(ctx, next, later), barrierinit.ReasonNotValidAtAcceptance)

	// The platform's certified epoch 1 is held to the same rule.
	admin2, node := newKey(t), newKey(t)
	clusterCA := newCA(t, "cluster CA")
	custody := trust(thumbprint(t, admin2.Public()), tenantCA.pool, clusterCA.pool)
	custody.At = later.At
	platform := certified(t, node, clusterCA.issue(t, node.Public()), unsigned(1))
	requireReason(t, NewBook(newMemKV(), nil).Claim(ctx, platform, custody), barrierinit.ReasonNotValidAtAcceptance)
}

// A Trust with no At accepts a write at the default clock, now. The test
// certificates are valid for an hour either side of testNow, which is past:
// at now the signer has expired, so a new write is refused, while the first
// admin's claim, which has no certificate, and a retry of a policy accepted
// while the certificate was valid succeed.
func TestBook_DefaultClockIsNow(t *testing.T) {
	if !time.Now().After(testNow.Add(time.Hour)) {
		t.Skip("the test certificates are still valid at the wall clock")
	}
	ctx := context.Background()
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	valid := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	now := valid
	now.At = time.Time{}

	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), now); err != nil {
		t.Fatalf("Claim at the default clock: %v", err)
	}
	p := certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(2, "node-d"))
	requireReason(t, book.Advance(ctx, p, now), barrierinit.ReasonNotValidAtAcceptance)
	if err := book.Advance(ctx, p, valid); err != nil {
		t.Fatalf("Advance while valid: %v", err)
	}
	if err := book.Advance(ctx, p, now); err != nil {
		t.Fatalf("Advance retry at the default clock: %v", err)
	}
	if cur, found, err := book.Current(ctx, "acme", now); err != nil || !found || cur.Epoch != 2 {
		t.Fatalf("Current at the default clock = epoch %d, %v, %v; want epoch 2", cur.Epoch, found, err)
	}
}

// Current returns a recorded policy only when it verifies against the
// tenant's trust: a record whose signature is missing, whose algorithm the
// cluster refuses or whose signer is outside the tenant's chain is
// *CorruptRecordError wrapping the *PolicyError, and reports no policy.
func TestBook_CurrentVerifiesTheRecord(t *testing.T) {
	ctx := context.Background()
	admin, intruder := newKey(t), newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	good := signed(t, admin, unsigned(1))

	noSignature := good
	noSignature.Signature = nil
	noAlgorithms := tr
	noAlgorithms.Algorithms = nil

	cases := map[string]struct {
		record Policy
		trust  Trust
		reason barrierinit.Reason
	}{
		"missing signature":   {noSignature, tr, ""},
		"forbidden algorithm": {good, noAlgorithms, ReasonAlgorithmRefused},
		"foreign signer":      {signed(t, intruder, unsigned(1)), tr, barrierinit.ReasonWrongSigner},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(c.record)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			kv := newMemKV()
			kv.m[Prefix+"acme"] = raw
			p, found, err := NewBook(kv, nil).Current(ctx, "acme", c.trust)
			var bad *CorruptRecordError
			if !errors.As(err, &bad) || found || p.Epoch != 0 {
				t.Fatalf("Current = %+v, %v, %v; want no policy and *CorruptRecordError", p, found, err)
			}
			var pe *PolicyError
			if !errors.As(err, &pe) {
				t.Fatalf("Current error %v does not wrap *PolicyError", err)
			}
			if c.reason != "" && pe.Reason != c.reason {
				t.Fatalf("reason = %q, want %q", pe.Reason, c.reason)
			}
		})
	}

	kv := newMemKV()
	if err := NewBook(kv, nil).Claim(ctx, good, tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if p, found, err := NewBook(kv, nil).Current(ctx, "acme", tr); err != nil || !found || p.Epoch != 1 {
		t.Fatalf("Current = %+v, %v, %v; want epoch 1", p, found, err)
	}
}
