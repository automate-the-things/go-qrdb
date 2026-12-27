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

package authtest

import (
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// ServiceSecret is the secret of every client credential of Services.
const ServiceSecret = "correct horse"

// Services is an auth.ServiceCredentials over fixed logins, keyed by
// credential identifier. A certificate name or a client identifier is the
// credential identifier itself, and every secret is ServiceSecret. Err, when
// set, fails every read. Once reads run concurrently, Disable and Fail change
// them.
type Services struct {
	Logins map[string]auth.ServiceLogin
	Err    error

	mu sync.Mutex
}

// Disable refuses the login of credentialID from now on.
func (s *Services) Disable(credentialID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.Logins, credentialID)
}

// Fail fails every read with err from now on.
func (s *Services) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Err = err
}

// ServiceByCertificate returns the login of the credential name.
func (s *Services) ServiceByCertificate(_ context.Context, tenantID, _, name string) (auth.ServiceLogin, error) {
	return s.find(name, func(l auth.ServiceLogin) bool { return l.TenantID == tenantID })
}

// ServiceByClientCredential returns the login of the credential clientID.
func (s *Services) ServiceByClientCredential(_ context.Context, clientID string, secret []byte) (auth.ServiceLogin, error) {
	return s.find(clientID, func(auth.ServiceLogin) bool { return string(secret) == ServiceSecret })
}

// ServiceByCredential returns the login of credentialID when principalID
// holds it in tenantID.
func (s *Services) ServiceByCredential(_ context.Context, tenantID, principalID, credentialID string) (auth.ServiceLogin, error) {
	return s.find(credentialID, func(l auth.ServiceLogin) bool {
		return l.TenantID == tenantID && l.PrincipalID == principalID
	})
}

func (s *Services) find(credentialID string, holds func(auth.ServiceLogin) bool) (auth.ServiceLogin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return auth.ServiceLogin{}, s.Err
	}
	login, ok := s.Logins[credentialID]
	if !ok || !holds(login) {
		return auth.ServiceLogin{}, &auth.ServiceLoginRefusedError{Reason: "no such credential"}
	}
	return login, nil
}

// ServiceIdentity returns the identity login proves.
func ServiceIdentity(t testing.TB, login auth.ServiceLogin) *auth.Identity {
	t.Helper()
	creds := &Services{Logins: map[string]auth.ServiceLogin{login.CredentialID: login}}
	id, err := auth.ForwardedServiceLogin(context.Background(), creds, login.TenantID, login.PrincipalID, login.CredentialID)
	if err != nil {
		t.Fatalf("authtest: service login: %v", err)
	}
	return id
}
