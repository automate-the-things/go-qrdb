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

package serviceprincipal

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The reasons a login is refused for.
const (
	refusedCertificate = "no service principal of the tenant is bound to this certificate"
	refusedClient      = "client credential"
	refusedRemoved     = "the credential was removed"
	refusedDisabled    = "the service principal is disabled"
)

// LoginLookup returns the lookup that authenticates store's records. store
// must come from NewStore or NewRoutingStore: any other yields nil, with
// which every service login is refused.
func LoginLookup(store Store) auth.ServiceCredentials {
	s, ok := store.(*kvStore)
	if !ok || s == nil {
		return nil
	}
	return s
}

// ServiceByCertificate finds the principal of tenantID bound to the
// certificate name of issuer.
func (s *kvStore) ServiceByCertificate(ctx context.Context, tenantID, issuer, name string) (auth.ServiceLogin, error) {
	const op = "log in by certificate"
	tenantID, kv, err := s.open(tenant.WithTenantID(ctx, tenantID), "", op)
	if err != nil {
		return auth.ServiceLogin{}, err
	}
	id, err := kv.Get(ctx, certificateKey(tenantID, issuer, name))
	if err != nil {
		return auth.ServiceLogin{}, &StoreError{Op: op, Detail: "certificate lookup", Err: err}
	}
	if id == nil {
		return auth.ServiceLogin{}, &auth.ServiceLoginRefusedError{Reason: refusedCertificate}
	}
	p, err := s.loginRecord(ctx, tenantID, string(id), op)
	if err != nil {
		return auth.ServiceLogin{}, err
	}
	// The claim alone proves nothing: it may be what an interrupted bind
	// left.
	return admit(p, p.certificate(issuer, name), refusedCertificate)
}

// ServiceByClientCredential finds the principal clientID names and compares
// secret with the stored one in constant time. Until the secret is proved,
// every refusal reads the same.
func (s *kvStore) ServiceByClientCredential(ctx context.Context, clientID string, secret []byte) (auth.ServiceLogin, error) {
	const op = "log in by client credential"
	refused := &auth.ServiceLoginRefusedError{Reason: refusedClient}
	tenantID, principalID, credentialID, ok := parseClientID(clientID)
	if !ok || len(secret) == 0 {
		return auth.ServiceLogin{}, refused
	}
	ctx = tenant.WithTenantID(ctx, tenantID)
	p, err := s.loginRecord(ctx, tenantID, principalID, op)
	if err != nil {
		return auth.ServiceLogin{}, err
	}
	c := p.credential(func(c *Credential) bool { return c.Kind == CredentialClient && c.ID == credentialID })
	if c == nil {
		return auth.ServiceLogin{}, refused
	}
	if err := s.secretsReady(ctx); err != nil {
		return auth.ServiceLogin{}, err
	}
	held, err := s.secrets.CredentialRetrieveBuffer(ctx, c.SecretRef)
	if errors.Is(err, credentials.ErrCredentialNotFound) {
		return auth.ServiceLogin{}, refused
	}
	if err != nil {
		return auth.ServiceLogin{}, &StoreError{Op: op, Detail: "read secret", Err: err}
	}
	defer held.Destroy()
	same, err := held.EqualBytes(secret)
	if err != nil {
		return auth.ServiceLogin{}, &StoreError{Op: op, Detail: "compare secret", Err: err}
	}
	if !same {
		return auth.ServiceLogin{}, refused
	}
	return admit(p, c, refusedClient)
}

// ServiceByCredential finds the principal that still holds the credential.
func (s *kvStore) ServiceByCredential(ctx context.Context, tenantID, principalID, credentialID string) (auth.ServiceLogin, error) {
	p, err := s.loginRecord(ctx, tenantID, principalID, "log in again")
	if err != nil {
		return auth.ServiceLogin{}, err
	}
	return admit(p, p.credential(func(c *Credential) bool { return c.ID == credentialID }), refusedRemoved)
}

// ServiceRecordByName finds the record of tenantID's principal named name.
func (s *kvStore) ServiceRecordByName(ctx context.Context, tenantID, name string) (auth.ServiceRecord, bool, error) {
	const op = "check a delegation by name"
	tenantID, kv, err := s.open(tenant.WithTenantID(ctx, tenantID), "", op)
	if err != nil {
		return auth.ServiceRecord{}, false, err
	}
	id, err := kv.Get(ctx, nameKey(tenantID, name))
	if err != nil {
		return auth.ServiceRecord{}, false, &StoreError{Op: op, Detail: "name lookup", Err: err}
	}
	if id == nil {
		return auth.ServiceRecord{}, false, nil
	}
	p, err := s.loginRecord(ctx, tenantID, string(id), op)
	if err == nil && p != nil && p.Name != name {
		err = &StoreError{Op: op, Detail: "name index names a record of another name"}
	}
	return serviceRecord(p, err)
}

// ServiceRecordByID finds the record of tenantID's principal principalID.
func (s *kvStore) ServiceRecordByID(ctx context.Context, tenantID, principalID string) (auth.ServiceRecord, bool, error) {
	return serviceRecord(s.loginRecord(ctx, tenantID, principalID, "check a delegation"))
}

// serviceRecord is the part of p a delegation depends on.
func serviceRecord(p *ServicePrincipal, err error) (auth.ServiceRecord, bool, error) {
	if err != nil || p == nil {
		return auth.ServiceRecord{}, false, err
	}
	return auth.ServiceRecord{TenantID: p.TenantID, PrincipalID: p.ID, Active: p.State == StateActive}, true, nil
}

// loginRecord reads a record of tenantID for a login. One that is not there
// is nil: it holds no credential.
func (s *kvStore) loginRecord(ctx context.Context, tenantID, id, op string) (*ServicePrincipal, error) {
	tenantID, kv, err := s.open(tenant.WithTenantID(ctx, tenantID), "", op)
	if err != nil {
		return nil, err
	}
	p, _, err := read(ctx, kv, tenantID, id, op)
	var gone *NotFoundError
	if errors.As(err, &gone) {
		return nil, nil
	}
	return p, err
}

// admit is the login c proves for p, refused with reason when p does not hold
// it. Only an active principal logs in.
func admit(p *ServicePrincipal, c *Credential, reason string) (auth.ServiceLogin, error) {
	if p == nil || c == nil {
		return auth.ServiceLogin{}, &auth.ServiceLoginRefusedError{Reason: reason}
	}
	if p.State != StateActive {
		return auth.ServiceLogin{}, &auth.ServiceLoginRefusedError{Reason: refusedDisabled}
	}
	return auth.ServiceLogin{TenantID: p.TenantID, PrincipalID: p.ID, CredentialID: c.ID, Name: p.Name}, nil
}
