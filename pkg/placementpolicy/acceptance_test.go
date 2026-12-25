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
	"crypto/x509"
	"errors"
	"maps"
	"testing"
	"time"
)

// The book judges a new policy's signer certificate at the acceptance
// instant itself, not at its whole second: a write at the certificate's
// NotAfter is accepted, and one half a second later is refused.
func TestBook_AcceptanceTimeKeepsItsFraction(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	der := tenantCA.issue(t, holder.Public())
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	next := certified(t, holder, der, unsigned(2, "node-d", "node-e", "node-f"))

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	late := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	late.At = cert.NotAfter.Add(500 * time.Millisecond)
	requireReason(t, book.Advance(ctx, next, late), ReasonCertificateNotValidNow)

	atNotAfter := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	atNotAfter.At = cert.NotAfter
	if err := book.Advance(ctx, next, atNotAfter); err != nil {
		t.Fatalf("Advance at NotAfter: %v", err)
	}
}

// A policy the book accepted while its signer certificate was valid is
// acknowledged on a retry after the certificate expires -- the stored record
// is found and verified first, at its own issue time -- while a policy not
// yet stored is still judged at the acceptance time and refused.
func TestBook_RetryAfterExpiryOfStoredPolicy(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	now := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	later := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	later.At = testNow.Add(2 * time.Hour)

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), now); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	der := tenantCA.issue(t, holder.Public())
	second := certified(t, holder, der, unsigned(2, "node-d", "node-e", "node-f"))
	if err := book.Advance(ctx, second, now); err != nil {
		t.Fatalf("Advance while the certificate is valid: %v", err)
	}

	if err := book.Advance(ctx, second, later); err != nil {
		t.Fatalf("Advance retry after expiry: %v", err)
	}
	if err := book.Advance(ctx, certified(t, holder, der, unsigned(2, "node-d", "node-e", "node-f")), later); err != nil {
		t.Fatalf("Advance retry, signed again, after expiry: %v", err)
	}
	third := certified(t, holder, der, unsigned(3, "node-g", "node-h", "node-i"))
	requireReason(t, book.Advance(ctx, third, later), ReasonCertificateNotValidNow)
	if cur, _, err := book.Current(ctx, "acme", later); err != nil || cur.Epoch != 2 {
		t.Fatalf("Current = epoch %d, %v; want epoch 2", cur.Epoch, err)
	}

	// A certified epoch 1, signed by the platform, is retried the same way.
	platform := newCA(t, "cluster CA")
	custodyNow := trust("", nil, platform.pool)
	custodyLater := trust("", nil, platform.pool)
	custodyLater.At = later.At
	platformDER := platform.issue(t, holder.Public())
	first := certified(t, holder, platformDER, unsigned(1))
	custody := NewBook(newMemKV(), nil)
	if err := custody.Claim(ctx, first, custodyNow); err != nil {
		t.Fatalf("Claim (platform) while the certificate is valid: %v", err)
	}
	if err := custody.Claim(ctx, first, custodyLater); err != nil {
		t.Fatalf("Claim (platform) retry after expiry: %v", err)
	}
	var exists *PolicyExistsError
	if err := custody.Claim(ctx, certified(t, holder, platformDER, unsigned(1, "node-x", "node-y", "node-z")), custodyLater); !errors.As(err, &exists) {
		t.Fatalf("Claim (platform) of a different policy = %v, want *PolicyExistsError", err)
	}
	other := unsigned(1)
	other.Tenant = "globex"
	requireReason(t, custody.Claim(ctx, certified(t, holder, platformDER, other), custodyLater), ReasonCertificateNotValidNow)
}

// With no acceptance time configured (Trust.At zero) the book judges a new
// policy at the wall clock: a certificate valid now is accepted, one that
// expired a second ago is refused.
func TestBook_WritesAtTheDefaultClock(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	wall := time.Now()
	tenantCA := newCAValid(t, "acme CA", wall.Add(-time.Hour), wall.Add(time.Hour))
	tr := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	tr.At = time.Time{}

	at := func(p Policy) Policy {
		p.IssuedAt = wall.Unix()
		return p
	}
	ctx := context.Background()
	kv := newMemKV()
	book := NewBook(kv, nil)
	if err := book.Claim(ctx, signed(t, admin, at(unsigned(1))), tr); err != nil {
		t.Fatalf("Claim at the default clock: %v", err)
	}
	valid := tenantCA.issueValid(t, holder.Public(), wall.Add(-time.Minute), wall.Add(time.Hour))
	if err := book.Advance(ctx, certified(t, holder, valid, at(unsigned(2, "node-d", "node-e", "node-f"))), tr); err != nil {
		t.Fatalf("Advance at the default clock: %v", err)
	}

	issued := wall.Add(-30 * time.Minute)
	expired := tenantCA.issueValid(t, holder.Public(), wall.Add(-time.Hour), wall.Add(-time.Second))
	backdated := unsigned(3, "node-g", "node-h", "node-i")
	backdated.IssuedAt = issued.Unix()
	before := kv.snapshot()
	requireReason(t, book.Advance(ctx, certified(t, holder, expired, backdated), tr), ReasonCertificateNotValidNow)
	if after := kv.snapshot(); !maps.EqualFunc(before, after, bytes.Equal) {
		t.Fatalf("store changed by a refused Advance at the default clock")
	}

	// A certified first policy whose platform certificate was valid at its
	// issue time and has expired since is refused the same way, and nothing
	// is stored for its tenant.
	platform := newCAValid(t, "cluster CA", wall.Add(-time.Hour), wall.Add(time.Hour))
	custody := trust("", nil, platform.pool)
	custody.At = time.Time{}
	lapsed := platform.issueValid(t, holder.Public(), wall.Add(-time.Hour), wall.Add(-time.Second))
	first := unsigned(1)
	first.Tenant = "globex"
	first.IssuedAt = issued.Unix()
	requireReason(t, book.Claim(ctx, certified(t, holder, lapsed, first), custody), ReasonCertificateNotValidNow)
	if after := kv.snapshot(); !maps.EqualFunc(before, after, bytes.Equal) {
		t.Fatalf("store changed by a refused Claim at the default clock")
	}
}
