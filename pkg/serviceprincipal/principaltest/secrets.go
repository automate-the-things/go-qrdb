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

// Package principaltest gives the tests of the service principal's callers a
// credential store to run on.
package principaltest

import (
	"bytes"
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Issuer is a well-formed certificate issuer: the hex SHA-256 of a CA's
// SubjectPublicKeyInfo.
const Issuer = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"

// Secrets is a serviceprincipal.SecretStore in memory, one per tenant.
type Secrets struct {
	mu   sync.Mutex
	held map[secretKey][]byte
}

type secretKey struct{ tenant, name string }

var _ serviceprincipal.SecretStore = (*Secrets)(nil)

// NewSecrets returns an empty store.
func NewSecrets() *Secrets { return &Secrets{held: map[secretKey][]byte{}} }

func keyOf(ctx context.Context, name string) secretKey {
	return secretKey{tenant: tenant.FromContext(ctx), name: name}
}

// CredentialStore keeps value under name in the caller's tenant.
func (s *Secrets) CredentialStore(ctx context.Context, name string, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held[keyOf(ctx, name)] = bytes.Clone(value)
	return nil
}

// CredentialRetrieveBuffer returns the value held under name.
func (s *Secrets) CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.held[keyOf(ctx, name)]
	if !ok {
		return nil, credentials.ErrCredentialNotFound
	}
	return secure.NewBufferFromBytes(bytes.Clone(v))
}

// CredentialDelete removes the value held under name.
func (s *Secrets) CredentialDelete(ctx context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := keyOf(ctx, name)
	if _, ok := s.held[k]; !ok {
		return credentials.ErrCredentialNotFound
	}
	delete(s.held, k)
	return nil
}

// CredentialStrategy reports a store that seals its values.
func (s *Secrets) CredentialStrategy(context.Context) (string, error) {
	return credentials.StrategyBarrier, nil
}

// Len returns the number of values held over all tenants.
func (s *Secrets) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.held)
}
