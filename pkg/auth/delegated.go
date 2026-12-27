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
	"context"
	"crypto/x509"
	"errors"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Identity.Metadata keys a delegated identity carries, for the audit trail.
const (
	// DelegationSerialMetadataKey is the delegation certificate's serial, as
	// lowercase unpadded hex -- the form certificate revocation names it by.
	DelegationSerialMetadataKey = "delegation_serial"
)

// Delegation is the tenant-issued delegation a service principal
// authenticated with: a certificate the tenant's own login CA signed,
// naming Principal and the permissions (Scope) it may exercise inside the
// identity's tenant. See pkg/auth/delegation.
type Delegation struct {
	// Principal is the service principal the delegation names.
	Principal string

	// Scope is the delegation's permission scope. The permissions a request
	// holds are Scope intersected with the principal's own grants.
	Scope []string

	// Serial is the delegation certificate's serial, as lowercase unpadded
	// hex.
	Serial string

	// NotAfter is when the delegation certificate expires.
	NotAfter time.Time

	// Certificate is the delegation certificate's DER, so a node forwarding
	// the request carries the credential itself and the receiving node
	// verifies it again rather than trusting the forwarder's word for it.
	Certificate []byte
}

// DelegationOf returns the delegation id authenticated with, and whether it
// authenticated with one. Only MTLSAuthenticator, after verifying a
// delegation certificate in full, produces an identity for which it reports
// true. The returned value is a copy.
func DelegationOf(id *Identity) (Delegation, bool) {
	if id == nil || id.delegation == nil {
		return Delegation{}, false
	}
	d := *id.delegation
	d.Scope = slices.Clone(d.Scope)
	d.Certificate = slices.Clone(d.Certificate)
	return d, true
}

// TenantIssuerVerifier is the capability a delegation's issuer check needs
// beyond IssuerVerifier: that issuer is tenantID's OWN registered login CA
// (Key B) and nothing else -- not the cluster CA, not a static client CA,
// not a trust anchor. A tenant delegates through its own CA; no other CA
// can speak for it. *clienttrust.Pool implements it.
type TenantIssuerVerifier interface {
	VerifyTenantIssuer(ctx context.Context, tenantID string, issuer *x509.Certificate) error
}

// DelegatedPrincipals reports whether this node accepts tenant-issued
// delegations for the service principal named principal. It is asked at every
// verification of a delegation and its answer is never kept, so a principal
// it stops accepting is refused at its next call. An error is a failed
// lookup, and refuses the delegation.
type DelegatedPrincipals func(ctx context.Context, principal string) (bool, error)

// WithDelegatedPrincipals sets the lookup that says which service principals
// this node accepts tenant-issued delegations for. A delegation naming any
// other principal is refused, and so is every delegation when the lookup is
// nil (the default). It replaces an earlier WithDelegatedPrincipal, and a
// later one replaces it.
func WithDelegatedPrincipals(accepts DelegatedPrincipals) MTLSOption {
	return func(a *MTLSAuthenticator) {
		a.delegatedPrincipals = accepts
	}
}

// WithDelegatedPrincipal names the one service principal this node accepts
// tenant-issued delegations for: WithDelegatedPrincipals with a lookup of
// that name alone. An empty name accepts none. See docs/identity-rbac.
func WithDelegatedPrincipal(name string) MTLSOption {
	return WithDelegatedPrincipals(func(_ context.Context, principal string) (bool, error) {
		return name != "" && principal == name, nil
	})
}

// ErrForeignDelegationPrincipal is the cause of the DelegationRefusedError
// returned for a delegation naming a principal this node does not accept
// delegations for (WithDelegatedPrincipals, WithDelegatedPrincipal), or for
// any delegation when it accepts none.
var ErrForeignDelegationPrincipal = errors.New("auth: not the principal this node accepts delegations for")

// DelegationRefusedError reports that a client certificate carrying a
// delegation was refused. It matches ErrInvalidCertificate under errors.Is,
// so every transport classifies it as an unusable credential (401), and
// carries the reason and cause for logs and tests.
type DelegationRefusedError struct {
	// Reason says which check refused the delegation.
	Reason string

	// Err is the underlying cause, when there is one.
	Err error
}

// Error returns the invalid-certificate message with the reason appended.
func (e *DelegationRefusedError) Error() string {
	msg := ErrInvalidCertificate.Error() + ": delegation refused: " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap exposes both ErrInvalidCertificate and the cause, when one exists.
func (e *DelegationRefusedError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrInvalidCertificate}
	}
	return []error{ErrInvalidCertificate, e.Err}
}

// VerifyDelegation verifies a delegation certificate presented as DER --
// the form a forwarding node carries it in -- exactly as Authenticate
// verifies one presented on the connection, and returns the delegated
// identity. It needs an issuer verifier: without one there is no trust pool
// to build the chain against, and the certificate is refused.
func (a *MTLSAuthenticator) VerifyDelegation(ctx context.Context, der []byte) (*Identity, error) {
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, &DelegationRefusedError{Reason: "certificate does not parse", Err: err}
	}
	g, found, err := delegation.FromCertificate(leaf)
	if !found {
		return nil, &DelegationRefusedError{Reason: "certificate carries no delegation"}
	}
	if err != nil {
		return nil, &DelegationRefusedError{Reason: "malformed delegation", Err: err}
	}
	if a.issuerVerifier == nil {
		return nil, &DelegationRefusedError{Reason: "no trust pool to verify against"}
	}
	chain, err := a.issuerVerifier.VerifyPeerChain(ctx, leaf, nil)
	if err != nil {
		return nil, &DelegationRefusedError{Reason: "certificate does not verify", Err: err}
	}
	return a.authenticateDelegation(ctx, chain, g)
}

// authenticateDelegation admits a verified chain whose leaf carries the
// delegation g, or refuses it. It never falls back to reading the leaf as a
// user login: a certificate issued as a delegation is judged as one or not
// at all. Every check fails closed:
//
//   - the delegation names a principal this node accepts delegations for,
//     asked now (checkDelegatedPrincipal);
//   - the certificate's lifetime is within delegation.MaxLifetime, whatever
//     the issuing CA put in it;
//   - revocation is consulted and must answer. Unlike a user login, a
//     delegation is not admitted when revocation state is unreadable: a
//     sealed node has no tenant for it to act in anyway. A cached
//     not-revoked answer is not trusted (UncachedRevocationChecker), so
//     revoking the serial refuses the next call whatever the cache TTL;
//   - the certificate's service SPIFFE SAN names the grant's principal in
//     the grant's tenant, and its first Subject OU agrees with that tenant;
//     both are required;
//   - the tenant is not the system tenant: the platform cannot be delegated
//     to, and no platform CA can mint a delegation;
//   - the leaf's direct issuer is that tenant's own registered login CA;
//   - every service principal record the delegation rests on, its holder's
//     and its maker's, is there and not disabled, read now
//     (checkDelegationRecords).
func (a *MTLSAuthenticator) authenticateDelegation(ctx context.Context, chain []*x509.Certificate, g delegation.Grant) (*Identity, error) {
	leaf := chain[0]
	if err := a.checkDelegatedPrincipal(ctx, g.Principal); err != nil {
		return nil, err
	}
	if err := delegation.CheckLifetime(leaf); err != nil {
		return nil, &DelegationRefusedError{Reason: "lifetime", Err: err}
	}
	if a.revocation == nil {
		return nil, &DelegationRefusedError{Reason: "no revocation checker"}
	}
	// Revoking a delegation refuses its next call: a cached not-revoked
	// answer is not trusted here, whatever the cache TTL.
	var (
		revoked bool
		err     error
	)
	// A checker that can only answer from its cache would admit a revoked
	// delegation for the rest of its TTL, and a wrapper that embeds
	// RevocationChecker hides the uncached method of the checker it wraps:
	// either way the freshness promise cannot be kept, so admission fails
	// closed rather than falling back to the cached answer.
	u, ok := a.revocation.(UncachedRevocationChecker)
	if !ok {
		return nil, &DelegationRefusedError{Reason: "revocation checker cannot answer uncached"}
	}
	revoked, err = u.IsCertRevokedUncached(ctx, leaf)
	if err != nil {
		return nil, &RevocationCheckError{Err: err}
	}
	if revoked {
		return nil, ErrCertificateRevoked
	}
	if err := checkDelegationTenant(leaf, a.pinnedTrustDomain, g); err != nil {
		return nil, err
	}
	if tenantid.IsSystem(g.Tenant) {
		return nil, &DelegationRefusedError{Reason: "the system tenant cannot delegate"}
	}
	if err := a.checkTenantExists(ctx, g.Tenant); err != nil {
		return nil, err
	}
	tv, ok := a.issuerVerifier.(TenantIssuerVerifier)
	if !ok || len(chain) < 2 {
		return nil, &DelegationRefusedError{Reason: "issuer cannot be bound to the tenant"}
	}
	if err := tv.VerifyTenantIssuer(ctx, g.Tenant, chain[1]); err != nil {
		return nil, &DelegationRefusedError{Reason: "issuer is not tenant " + quoteTenant(g.Tenant) + "'s login CA", Err: err}
	}
	if err := a.checkDelegationRecords(ctx, g); err != nil {
		return nil, err
	}

	serial := ""
	if leaf.SerialNumber != nil {
		// pkg/cert.FormatSerial's form; pkg/cert imports this package, so
		// the one-line rule is restated rather than imported.
		serial = leaf.SerialNumber.Text(16)
	}
	return &Identity{
		Subject:  ServicePrincipalSubjectPrefix + g.Principal,
		TenantID: g.Tenant,
		Metadata: map[string]string{
			ServicePrincipalMetadataKey: g.Principal,
			DelegationSerialMetadataKey: serial,
			"tenant_source":             "spiffe",
		},
		delegation: &Delegation{
			Principal:   g.Principal,
			Scope:       slices.Clone(g.Scope),
			Serial:      serial,
			NotAfter:    leaf.NotAfter,
			Certificate: slices.Clone(leaf.Raw),
		},
	}, nil
}

// checkDelegatedPrincipal refuses a delegation naming a principal the node's
// lookup does not accept, and any delegation when there is no lookup or it
// fails: a principal is never admitted on an answer that could not be read.
func (a *MTLSAuthenticator) checkDelegatedPrincipal(ctx context.Context, principal string) error {
	accepted := false
	if a.delegatedPrincipals != nil {
		var err error
		if accepted, err = a.delegatedPrincipals(ctx, principal); err != nil {
			return &DelegationRefusedError{Reason: "accepted principals cannot be read", Err: err}
		}
	}
	if !accepted {
		return &DelegationRefusedError{Reason: "names principal " + principal, Err: ErrForeignDelegationPrincipal}
	}
	return nil
}

// checkDelegationRecords refuses g when a service principal it rests on is
// disabled or gone. A node that reads no records accepts only a delegation
// that names none.
func (a *MTLSAuthenticator) checkDelegationRecords(ctx context.Context, g delegation.Grant) error {
	if a.services == nil {
		if g.NamesRecords() {
			return &DelegationRefusedError{Reason: "this node reads no service principal records"}
		}
		return nil
	}
	holders, err := DelegationHolders(ctx, a.services, g.Tenant, g.Principal)
	if err != nil {
		return err
	}
	for _, r := range g.Holders {
		if !slices.Contains(holders, r) {
			return &DelegationRefusedError{Reason: "the service principal it was issued to is gone"}
		}
	}
	return CheckDelegationMaker(ctx, a.services, g.Maker)
}

// DelegationHolders returns the records of the service principal named
// principal that a delegation in tenantID rests on: the system tenant's and
// tenantID's own, those of the two that exist. A disabled one is a
// *DelegationRefusedError, and a read that failed a
// *ServiceLoginUnavailableError.
func DelegationHolders(ctx context.Context, records ServiceRecords, tenantID, principal string) ([]delegation.Record, error) {
	var holders []delegation.Record
	for _, home := range []string{tenantid.System, tenantID} {
		rec, found, err := records.ServiceRecordByName(ctx, home, principal)
		if err != nil {
			return nil, &ServiceLoginUnavailableError{Err: err}
		}
		if !found {
			continue
		}
		if !rec.Active {
			return nil, &DelegationRefusedError{Reason: "the service principal " + principal + " is disabled"}
		}
		holders = append(holders, delegation.Record{Tenant: rec.TenantID, ID: rec.PrincipalID})
	}
	return holders, nil
}

// CheckDelegationMaker refuses, as DelegationHolders does, a delegation whose
// maker is disabled or gone. A zero maker is a user's delegation and passes.
func CheckDelegationMaker(ctx context.Context, records ServiceRecords, maker delegation.Record) error {
	if maker.IsZero() {
		return nil
	}
	rec, found, err := records.ServiceRecordByID(ctx, maker.Tenant, maker.ID)
	if err != nil {
		return &ServiceLoginUnavailableError{Err: err}
	}
	if !found || !rec.Active {
		return &DelegationRefusedError{Reason: "the service principal that made it is disabled or gone"}
	}
	return nil
}

// checkDelegationTenant checks that leaf names g's tenant the way every
// tenant-principal certificate must (TenantFromClientCert): a first Subject OU
// and a workload SPIFFE ID SAN under the tenant's trust domain that agree,
// the SAN naming g's principal as a service, spiffe://<tenant>/svc/<principal>.
// Either field alone is refused.
func checkDelegationTenant(leaf *x509.Certificate, clusterTrustDomain string, g delegation.Grant) error {
	id, err := clientWorkload(leaf, clusterTrustDomain)
	if err != nil {
		return err
	}
	if id.TrustDomain != g.Tenant || id.Kind != spiffe.KindService || id.Name != g.Principal {
		return &DelegationRefusedError{Reason: "SPIFFE SAN does not name the delegated service in the delegated tenant"}
	}
	return nil
}
