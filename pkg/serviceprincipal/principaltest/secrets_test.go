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

package principaltest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestSecretsAreHeldPerTenant holds the fake to the contract the store relies
// on: a value is found only in the tenant that kept it.
func TestSecretsAreHeldPerTenant(t *testing.T) {
	s := NewSecrets()
	acme := tenant.WithTenantID(context.Background(), "acme")
	globex := tenant.WithTenantID(context.Background(), "globex")
	if err := s.CredentialStore(acme, "a", []byte("value")); err != nil || s.Len() != 1 {
		t.Fatalf("store: %v, %d held", err, s.Len())
	}
	buf, err := s.CredentialRetrieveBuffer(acme, "a")
	if err != nil {
		t.Fatalf("retrieve: %v", err)
	}
	if same, err := buf.EqualBytes([]byte("value")); err != nil || !same {
		t.Fatalf("retrieved another value: %v", err)
	}
	buf.Destroy()
	if _, err := s.CredentialRetrieveBuffer(globex, "a"); !errors.Is(err, credentials.ErrCredentialNotFound) {
		t.Fatalf("retrieve from another tenant: %v", err)
	}
	if err := s.CredentialDelete(globex, "a"); !errors.Is(err, credentials.ErrCredentialNotFound) {
		t.Fatalf("delete from another tenant: %v", err)
	}
	if err := s.CredentialDelete(acme, "a"); err != nil || s.Len() != 0 {
		t.Fatalf("delete: %v, %d held", err, s.Len())
	}
	if strategy, err := s.CredentialStrategy(acme); err != nil || strategy != credentials.StrategyBarrier {
		t.Fatalf("strategy = %q, %v", strategy, err)
	}
}
