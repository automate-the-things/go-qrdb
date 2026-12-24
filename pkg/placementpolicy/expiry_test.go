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
	"time"
)

// A signer whose certificate has expired cannot write a new policy by
// back-dating its IssuedAt to when the certificate was valid: the book judges
// the certificate at its own acceptance time too, and the epoch stays put.
// The same record still verifies at its issue time (Verify), so a policy
// accepted while the certificate was valid keeps verifying after it expires.
func TestBookRefusesExpiredSignerCertificate(t *testing.T) {
	admin, holder := newKey(t), newKey(t)
	tenantCA := newCA(t, "acme CA")
	// The test certificates are valid for testNow ± 1h.
	later := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	later.At = testNow.Add(2 * time.Hour)

	ctx := context.Background()
	book := NewBook(newMemKV(), nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1)), later); err != nil {
		t.Fatalf("Claim (first admin, no certificate): %v", err)
	}

	backdated := certified(t, holder, tenantCA.issue(t, holder.Public()), unsigned(2, "node-evil"))
	if err := Verify(backdated, later); err != nil {
		t.Fatalf("Verify at issue time: %v", err)
	}
	requireReason(t, book.Advance(ctx, backdated, later), ReasonCertificateNotValidNow)
	if cur, _, err := book.Current(ctx, "acme", later); err != nil || cur.Epoch != 1 {
		t.Fatalf("Current after refused advance = epoch %d, %v; want epoch 1", cur.Epoch, err)
	}

	// Accepted while valid, it keeps verifying after the certificate expires.
	now := trust(thumbprint(t, admin.Public()), tenantCA.pool, nil)
	if err := book.Advance(ctx, backdated, now); err != nil {
		t.Fatalf("Advance while the certificate is valid: %v", err)
	}
	if cur, _, err := book.Current(ctx, "acme", later); err != nil || cur.Epoch != 2 {
		t.Fatalf("Current after expiry = epoch %d, %v; want epoch 2", cur.Epoch, err)
	}

	// A certified epoch 1 is judged at acceptance the same way.
	platform := newCA(t, "cluster CA")
	custody := trust("", nil, platform.pool)
	custody.At = later.At
	first := certified(t, holder, platform.issue(t, holder.Public()), unsigned(1))
	requireReason(t, NewBook(newMemKV(), nil).Claim(ctx, first, custody), ReasonCertificateNotValidNow)
}
