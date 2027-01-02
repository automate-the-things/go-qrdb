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

package certenroll

import "strconv"

// InvalidCertificateError is returned when a bring-your-own certificate (or
// its chain) does not decode.
type InvalidCertificateError struct {
	Err error
}

// Error describes the refusal.
func (e *InvalidCertificateError) Error() string {
	return "certenroll: the certificate does not decode: " + e.Err.Error()
}

// Unwrap returns the decode cause.
func (e *InvalidCertificateError) Unwrap() error { return e.Err }

// IdentityMismatchError is returned when a certificate would authenticate as
// someone other than the account it is being enrolled on.
type IdentityMismatchError struct {
	TenantID     string
	Username     string
	CertTenantID string
	CertUsername string
	Err          error
}

// Error names both identities.
func (e *IdentityMismatchError) Error() string {
	msg := "certenroll: the certificate does not authenticate as " + strconv.Quote(e.Username) +
		" in tenant " + strconv.Quote(e.TenantID)
	if e.Err != nil {
		return msg + ": " + e.Err.Error()
	}
	return msg + "; it names " + strconv.Quote(e.CertUsername) + " in tenant " + strconv.Quote(e.CertTenantID)
}

// Unwrap returns the tenant-derivation cause, when there was one.
func (e *IdentityMismatchError) Unwrap() error { return e.Err }

// IssuedCertificateUnreadableError is returned when the certificate an issuer
// returned does not decode -- a defective CertProvider.
type IssuedCertificateUnreadableError struct {
	Err error
}

// Error describes the defect.
func (e *IssuedCertificateUnreadableError) Error() string {
	return "certenroll: the issued certificate does not decode: " + e.Err.Error()
}

// Unwrap returns the decode cause.
func (e *IssuedCertificateUnreadableError) Unwrap() error { return e.Err }
