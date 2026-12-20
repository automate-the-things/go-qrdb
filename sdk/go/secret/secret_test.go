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
