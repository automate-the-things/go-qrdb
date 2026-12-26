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

package cert

import "context"

// CertProvider is the pluggable certificate management interface.
// Implementations issue client certificates signed by a CA and manage
// revocation.
//
// There is deliberately no server-side PKCS#12 export here: encoding one
// requires the certificate's private key, and no private key may reach a
// node (go-qrdb security review). A PKCS#12 archive is built LOCALLY, by
// whoever already holds the key, with the package-level EncodePKCS12.
type CertProvider interface {
	// IssueClientCert signs a client certificate for req.PublicKey, naming
	// req.Username in req.TenantID, with that tenant's own CA. It never
	// generates a key.
	//
	// BREAKING: this replaces GenerateClientCert, which generated the
	// client's private key on the server and returned it.
	IssueClientCert(ctx context.Context, req *IssueRequest) (*IssuedCert, error)

	// RevokeCert marks a certificate serial as revoked and reports what it
	// found: RevokeResult.Outcome distinguishes a certificate this node
	// holds a record for from a deny-by-serial revocation of one it does
	// not. Both are successes -- the marker is written unconditionally,
	// before the outcome is even determined -- which is why the
	// distinction is carried in the result rather than the error return.
	//
	// BREAKING (go-qrdb#287): this method previously returned only error.
	RevokeCert(ctx context.Context, serial string) (*RevokeResult, error)

	// IsRevoked checks whether a certificate serial is revoked.
	IsRevoked(ctx context.Context, serial string) (bool, error)

	// TenantForSerial reports which tenant owns the issued certificate
	// bearing the given serial, and whether this node holds such a record.
	//
	// RevokeCert takes only a serial, and a serial carries no tenant, so
	// this is the only way an authorization layer can establish the TARGET
	// of a revocation rather than assuming the caller's own tenant. found ==
	// false is the deny-by-serial case (permission.CertsRevokeCross).
	TenantForSerial(ctx context.Context, serial string) (tenantID string, found bool, err error)

	// ListCerts lists all issued client certificates for a tenant.
	ListCerts(ctx context.Context, tenantID string) ([]*CertRecord, error)
}
