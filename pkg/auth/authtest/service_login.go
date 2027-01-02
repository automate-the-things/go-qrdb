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

// Record is one service principal record of Services.
type Record struct {
	auth.ServiceRecord
	Name string
}

// Services is an auth.ServiceCredentials over fixed logins, keyed by
// credential identifier. A certificate name or a client identifier is the
// credential identifier itself, and every secret is ServiceSecret. Err, when
// set, fails every read. Once reads run concurrently, Disable and Fail change
// them.
type Services struct {
	Logins map[string]auth.ServiceLogin
	Err    error
	// Records are the service principal records delegations rest on.
	Records []Record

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

// SetRecords replaces Records from now on.
func (s *Services) SetRecords(records ...Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Records = records
}

// ServiceRecordByName returns the record of tenantID named name.
func (s *Services) ServiceRecordByName(_ context.Context, tenantID, name string) (auth.ServiceRecord, bool, error) {
	return s.record(func(r Record) bool { return r.TenantID == tenantID && r.Name == name })
}

// ServiceRecordByID returns the record of tenantID with the identifier.
func (s *Services) ServiceRecordByID(_ context.Context, tenantID, principalID string) (auth.ServiceRecord, bool, error) {
	return s.record(func(r Record) bool { return r.TenantID == tenantID && r.PrincipalID == principalID })
}

func (s *Services) record(is func(Record) bool) (auth.ServiceRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Err != nil {
		return auth.ServiceRecord{}, false, s.Err
	}
	for _, r := range s.Records {
		if is(r) {
			return r.ServiceRecord, true, nil
		}
	}
	return auth.ServiceRecord{}, false, nil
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
