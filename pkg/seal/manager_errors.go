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

package seal

// InvalidShareError is returned when an invalid or malformed share is
// submitted during the unseal process.
type InvalidShareError struct {
	Reason string
}

func (e *InvalidShareError) Error() string {
	return "qrdb/seal: invalid share: " + e.Reason
}

// BarrierSealedError is returned when encrypt or decrypt is attempted
// while the encryption barrier is sealed.
type BarrierSealedError struct{}

func (e *BarrierSealedError) Error() string {
	return "qrdb/seal: encryption barrier is sealed"
}

// DEKDerivationError is returned when data encryption key derivation fails.
type DEKDerivationError struct {
	TenantID string
	Err      error
}

func (e *DEKDerivationError) Error() string {
	msg := "qrdb/seal: DEK derivation failed for tenant " + e.TenantID
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *DEKDerivationError) Unwrap() error { return e.Err }

// InvalidConfigError is returned when the manager configuration is invalid.
type InvalidConfigError struct {
	Field  string
	Reason string
}

func (e *InvalidConfigError) Error() string {
	return "qrdb/seal: invalid config: " + e.Field + ": " + e.Reason
}

// TenantDEKNotFoundError is returned when no DEK exists for a tenant.
type TenantDEKNotFoundError struct {
	TenantID string
}

func (e *TenantDEKNotFoundError) Error() string {
	return "qrdb/seal: tenant DEK not found: " + e.TenantID
}
