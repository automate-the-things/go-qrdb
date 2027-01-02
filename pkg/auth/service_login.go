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

package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// MethodServiceCredential is the name ServiceCredentialAuthenticator reports.
const MethodServiceCredential = "service_credential"

// maxServiceCredentialHeader bounds the Authorization value decoded as a
// client credential.
const maxServiceCredentialHeader = 1024

// ErrServiceLoginRefused is the cause every *ServiceLoginRefusedError
// carries. It is a verdict on a credential, never an authenticator's decline.
var ErrServiceLoginRefused = &AuthError{Code: "unauthenticated", Message: "service credential is not accepted"}

// ServiceLoginRefusedError reports that a credential proves no service
// principal that may log in. Every transport answers it as an unusable
// credential (401).
type ServiceLoginRefusedError struct {
	// Reason says which check refused the login.
	Reason string
	// Err is the underlying cause, when there is one.
	Err error
}

func (e *ServiceLoginRefusedError) Error() string {
	msg := ErrServiceLoginRefused.Error() + ": " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap exposes ErrServiceLoginRefused and the cause, when one exists.
func (e *ServiceLoginRefusedError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrServiceLoginRefused}
	}
	return []error{ErrServiceLoginRefused, e.Err}
}

// ServiceLoginUnavailableError reports that this node could not read what
// decides a service login. The credential was not judged: the login is
// refused, and a retry may succeed.
type ServiceLoginUnavailableError struct {
	Err error
}

func (e *ServiceLoginUnavailableError) Error() string {
	msg := "qrdb/auth: service login cannot be decided"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the failure of the read.
func (e *ServiceLoginUnavailableError) Unwrap() error { return e.Err }

// ServiceLogin is the service principal a credential proves.
type ServiceLogin struct {
	// TenantID is the principal's tenant.
	TenantID string
	// PrincipalID is the identifier of the principal's record.
	PrincipalID string
	// CredentialID is the record's identifier of the credential.
	CredentialID string
	// Name is the principal's name.
	Name string
}

// ServiceCredentials finds the service principal a credential proves. It is
// asked at every authentication and its answer is not kept. A credential that
// proves none, or a disabled one, is a *ServiceLoginRefusedError; any other
// error is a read that failed. pkg/serviceprincipal implements it.
type ServiceCredentials interface {
	// ServiceByCertificate finds the principal of tenantID bound to the
	// certificate name of issuer, a ServiceIssuer value. The caller has
	// verified that issuer is the tenant's own authority.
	ServiceByCertificate(ctx context.Context, tenantID, issuer, name string) (ServiceLogin, error)
	// ServiceByClientCredential finds the principal clientID names and
	// checks secret.
	ServiceByClientCredential(ctx context.Context, clientID string, secret []byte) (ServiceLogin, error)
	// ServiceByCredential finds the principal that still holds the
	// credential. A node asks it for a request a cluster peer authenticated
	// and forwarded.
	ServiceByCredential(ctx context.Context, tenantID, principalID, credentialID string) (ServiceLogin, error)

	// A delegation depends on the records of the service principals it names.
	ServiceRecords
}

// ServiceRecord is what a delegation depends on in a service principal's
// record.
type ServiceRecord struct {
	// TenantID is the principal's tenant.
	TenantID string
	// PrincipalID is the record's identifier.
	PrincipalID string
	// Active reports whether the principal may act: it is not disabled.
	Active bool
}

// ServiceRecords reads service principal records from the replicated store.
// It is asked at every use of a delegation and its answer is not kept. An
// error is a read that failed.
type ServiceRecords interface {
	// ServiceRecordByName finds tenantID's principal named name, and
	// reports false when there is none.
	ServiceRecordByName(ctx context.Context, tenantID, name string) (ServiceRecord, bool, error)
	// ServiceRecordByID finds tenantID's principal of an identifier, and
	// reports false when there is none.
	ServiceRecordByID(ctx context.Context, tenantID, principalID string) (ServiceRecord, bool, error)
}

// ServiceLoginOf returns the service principal id logged in as, and whether
// it did. Only this package marks an identity so, after ServiceCredentials
// answered.
func ServiceLoginOf(id *Identity) (ServiceLogin, bool) {
	if id == nil || id.service == nil {
		return ServiceLogin{}, false
	}
	return *id.service, true
}

// ServiceHeld reports whether id is a service principal's, by its own login or
// by a delegation, so that it stops being good, on a connection already open
// too, once a record it rests on is disabled or deleted.
func ServiceHeld(id *Identity) bool {
	_, login := ServiceLoginOf(id)
	_, delegated := DelegationOf(id)
	return login || delegated
}

// serviceIdentity turns a ServiceCredentials answer about tenantID into the
// identity it proves.
func serviceIdentity(tenantID string, login ServiceLogin, err error) (*Identity, error) {
	var refused *ServiceLoginRefusedError
	switch {
	case errors.As(err, &refused):
		return nil, refused
	case err != nil:
		return nil, &ServiceLoginUnavailableError{Err: err}
	case login.TenantID != tenantID || login.PrincipalID == "" || login.CredentialID == "" || login.Name == "":
		return nil, &ServiceLoginRefusedError{Reason: "the record found is not one of the credential's tenant"}
	}
	return &Identity{
		Subject:  ServicePrincipalSubjectPrefix + login.Name,
		TenantID: tenantID,
		Metadata: map[string]string{},
		service:  &login,
	}, nil
}

// ForwardedServiceLogin rebuilds the identity of a service login a cluster
// peer authenticated, from this node's own read of the record: a credential
// removed or a principal disabled since is refused.
func ForwardedServiceLogin(ctx context.Context, creds ServiceCredentials, tenantID, principalID, credentialID string) (*Identity, error) {
	if creds == nil {
		return nil, &ServiceLoginRefusedError{Reason: "this node accepts no service credentials"}
	}
	login, err := creds.ServiceByCredential(ctx, tenantID, principalID, credentialID)
	return serviceIdentity(tenantID, login, err)
}

// ServiceIssuer is the issuer a certificate binding names: the lowercase hex
// SHA-256 of the issuing CA's SubjectPublicKeyInfo. A CA certificate renewed
// over the same key keeps it.
func ServiceIssuer(ca *x509.Certificate) string {
	sum := sha256.Sum256(ca.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// TenantAuthorityVerifier is what a service certificate's issuer check needs
// beyond IssuerVerifier: that the chain (leaf first) is of tenantID's own
// authority, its login CA or a trust anchor it registered, and not of the
// cluster CA or a CA the listener trusts for every tenant.
// *clienttrust.Pool implements it.
type TenantAuthorityVerifier interface {
	VerifyTenantAuthority(ctx context.Context, tenantID string, chain []*x509.Certificate) error
}

// WithServiceCredentials sets where the service principal of a svc workload
// certificate is found. Without it every such certificate is refused.
func WithServiceCredentials(creds ServiceCredentials) MTLSOption {
	return func(a *MTLSAuthenticator) { a.services = creds }
}

// authenticateService admits a svc workload certificate as the principal it
// is bound to, or refuses it; it is never read as a user. id is the
// certificate's workload identity, whose tenant exists.
func (a *MTLSAuthenticator) authenticateService(ctx context.Context, id spiffe.ID, chains [][]*x509.Certificate) (*Identity, error) {
	if a.services == nil {
		return nil, &ServiceLoginRefusedError{Reason: "this node accepts no service certificates"}
	}
	verifier, ok := a.issuerVerifier.(TenantAuthorityVerifier)
	if !ok {
		return nil, &ServiceLoginRefusedError{Reason: "issuer cannot be bound to the tenant"}
	}
	refused := &ServiceLoginRefusedError{Reason: "issuer is not an authority of tenant " + quoteTenant(id.TrustDomain)}
	for _, chain := range chains {
		if len(chain) < 2 {
			continue
		}
		if err := verifier.VerifyTenantAuthority(ctx, id.TrustDomain, chain); err != nil {
			refused.Err = err
			continue
		}
		login, err := a.services.ServiceByCertificate(ctx, id.TrustDomain, ServiceIssuer(chain[1]), id.Name)
		found, err := serviceIdentity(id.TrustDomain, login, err)
		if err == nil {
			return found, nil
		}
		// Another verified chain may name the issuer the certificate is
		// bound under; a failed read decides nothing and ends the login.
		if !errors.As(err, &refused) {
			return nil, err
		}
	}
	return nil, refused
}

// ServiceCredentialAuthenticator authenticates a service principal by its
// client credential, sent as HTTP Basic credentials: the client identifier as
// the user name and the secret as the password (RFC 6749 section 2.3.1).
type ServiceCredentialAuthenticator struct {
	creds   ServiceCredentials
	tenants TenantDirectory
}

// NewServiceCredentialAuthenticator builds the authenticator over creds. A
// client identifier naming a tenant that tenants does not know is refused
// before any store is opened; a nil tenants skips that check.
func NewServiceCredentialAuthenticator(creds ServiceCredentials, tenants TenantDirectory) *ServiceCredentialAuthenticator {
	return &ServiceCredentialAuthenticator{creds: creds, tenants: tenants}
}

// Name returns MethodServiceCredential.
func (a *ServiceCredentialAuthenticator) Name() string { return MethodServiceCredential }

// Authenticate declines with ErrUnauthenticated when the request carries no
// Basic credentials naming a client of a tenant.
func (a *ServiceCredentialAuthenticator) Authenticate(ctx context.Context) (*Identity, error) {
	if a.creds == nil {
		return nil, ErrUnauthenticated
	}
	raw := decodeBasic(HTTPAuthorizationFromContext(ctx))
	defer secure.Wipe(raw)
	client, secret, found := bytes.Cut(raw, []byte{':'})
	if !found {
		return nil, ErrUnauthenticated
	}
	clientID := string(client)
	tenantID, _, found := strings.Cut(clientID, "/")
	if !found || tenantID == "" {
		return nil, ErrUnauthenticated
	}
	if err := checkTenant(ctx, a.tenants, tenantID); err != nil {
		var unknown *UnknownTenantError
		if errors.As(err, &unknown) {
			return nil, &ServiceLoginRefusedError{Reason: "client credential"}
		}
		return nil, err
	}
	login, err := a.creds.ServiceByClientCredential(ctx, clientID, secret)
	return serviceIdentity(tenantID, login, err)
}

// decodeBasic returns the decoded credentials of a Basic Authorization
// value, or nil for any other value. The caller wipes them.
func decodeBasic(header string) []byte {
	const scheme = "basic "
	if len(header) <= len(scheme) || len(header) > maxServiceCredentialHeader || !strings.EqualFold(header[:len(scheme)], scheme) {
		return nil
	}
	raw, err := base64.StdEncoding.DecodeString(header[len(scheme):])
	if err != nil {
		secure.Wipe(raw)
		return nil
	}
	return raw
}
