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

// Package cert provides pluggable certificate management with a default
// implementation that uses barrier-sealed CA key material. Client
// certificates are signed by an internal CA whose private key is
// encrypted at rest via the EncryptionBarrier and held in secure memory
// while unsealed.
package cert

import (
	"crypto"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
)

// IssueRequest carries the parameters of a client certificate issued for a
// public key whose private half the requester holds. The provider never
// generates a client's key: it signs the one the requester proved it holds
// (ParseCSR), so no private key ever leaves the client.
type IssueRequest struct {
	// Username sets the certificate Common Name (CN) and the name in its
	// SPIFFE URI SAN, spiffe://<TenantID>/user/<Username>.
	Username string

	// TenantID sets the certificate Organizational Unit (OU) and the trust
	// domain of its SPIFFE URI SAN, which every client certificate carries:
	// the provider issues none without a configured trust domain
	// (WithTrustDomain). It also selects the tenant's own Key B CA that signs.
	TenantID string

	// PublicKey is the key the certificate certifies. It must pass
	// CheckClientKey.
	PublicKey crypto.PublicKey

	// TTL is the certificate validity period. Zero means the provider's
	// default TTL is used -- for a delegation, delegation.DefaultLifetime.
	TTL time.Duration

	// Delegation, when set, makes the certificate a delegation: it carries
	// the grant as a critical extension, its SPIFFE URI SAN is
	// spiffe://<TenantID>/svc/<principal> rather than a user's, and its lifetime
	// is capped at delegation.MaxLifetime. Username must then be
	// auth.ServicePrincipalSubjectPrefix plus the principal, and TenantID the
	// grant's tenant, which may not be the system tenant.
	Delegation *delegation.Grant
}

// IssuedCert is a signed client certificate. It carries no private key: the
// requester keeps that.
type IssuedCert struct {
	// CertPEM is the PEM-encoded X.509 client certificate.
	CertPEM []byte

	// Serial is the hexadecimal serial number of the certificate.
	Serial string

	// NotAfter is the end of the certificate's validity window.
	NotAfter time.Time
}

// RevokeOutcome reports what RevokeCert (or RevokeCertResult) found when it
// wrote a revocation marker for a serial. Both values are SUCCESSES: the
// marker is written unconditionally, before either outcome is determined, so
// the outcome describes what was found, never what was done. See
// RevokeResult and go-qrdb#287.
type RevokeOutcome int

const (
	// RevokeOutcomeRecordUpdated means this node held a CertRecord for the
	// serial, and its Revoked display field was updated alongside the
	// marker.
	RevokeOutcomeRecordUpdated RevokeOutcome = iota

	// RevokeOutcomeDenyBySerial means no local CertRecord matched the
	// serial -- the certificate may have been issued by a peer, or its
	// record pruned. The marker was still written: this is a deliberate,
	// successful deny-by-serial revocation, not a failure. See "Deny-by
	// serial" in docs/certificate-authority/architecture.md.
	RevokeOutcomeDenyBySerial
)

// String renders the outcome for logs and CLI output.
func (o RevokeOutcome) String() string {
	switch o {
	case RevokeOutcomeRecordUpdated:
		return "record_updated"
	case RevokeOutcomeDenyBySerial:
		return "deny_by_serial"
	default:
		return "unknown"
	}
}

// RevokeResult reports what a revocation did, distinguishing a revocation of
// a certificate this node holds a record for from a deny-by-serial
// revocation of one it does not -- the distinction RevokeCert's plain error
// return cannot express without lying about one of the two cases (both are
// successes). See RevokeOutcome.
type RevokeResult struct {
	// Serial is the revoked certificate serial, echoing the request.
	Serial string

	// Outcome reports whether a local CertRecord matched.
	Outcome RevokeOutcome
}

// RecordFound reports whether this node held a CertRecord for the revoked
// serial. It is the bool projection of Outcome that transports serialize,
// since the two-value enum only exists in Go call sites.
func (r *RevokeResult) RecordFound() bool {
	return r.Outcome == RevokeOutcomeRecordUpdated
}

// CertRecord is the metadata stored in KVStore for each issued certificate.
type CertRecord struct {
	// Serial is the hexadecimal serial number of the certificate.
	Serial string `json:"serial"`

	// Username is the Common Name (CN) of the certificate subject.
	Username string `json:"username"`

	// TenantID is the Organizational Unit (OU) of the certificate subject.
	TenantID string `json:"tenantID"`

	// IssuedAt is the time the certificate was issued.
	IssuedAt time.Time `json:"issuedAt"`

	// ExpiresAt is the time the certificate expires.
	ExpiresAt time.Time `json:"expiresAt"`

	// Revoked indicates whether the certificate has been revoked.
	Revoked bool `json:"revoked"`

	// Delegation is the grant a delegation certificate carries; nil for
	// every other certificate.
	Delegation *delegation.Grant `json:"delegation,omitempty"`
}
