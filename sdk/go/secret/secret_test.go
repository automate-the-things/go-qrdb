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

package secret_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/secret"
)

// The SDK exports the tenant-scoped credential retrieve and its errors: a
// retrieve built without a system credential service fails closed, directly
// and through a CredentialResolver.
func TestNewTenantScopedCredentialRetrieve_Exported(t *testing.T) {
	retrieve := secret.NewTenantScopedCredentialRetrieve(nil, nil, nil, nil)
	if _, err := retrieve(context.Background(), "db-pass"); !errors.Is(err, secret.ErrNilSystemCredentialService) {
		t.Fatalf("err = %v, want ErrNilSystemCredentialService", err)
	}
	if secret.ErrTenantCredentialStoreUnavailable == nil {
		t.Fatal("ErrTenantCredentialStoreUnavailable is nil")
	}
	resolver := secret.NewCredentialResolver(retrieve)
	if _, err := resolver.Resolve(context.Background(), "credential://db-pass"); err == nil {
		t.Fatal("a credential resolved with no credential service")
	}
}
