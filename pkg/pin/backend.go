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

package pin

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// PINBackend is the canonical interface every PIN management implementation
// satisfies. The interface is owned by qrdb so consumers across the stack
// (qrdb's ceremony, go-quicbaas's SDK, go-trusted-platform's CLI) all
// program against a single contract.
//
// Backends fall into two categories:
//
//   - Software (qrdb/pkg/pin.SoftwareBackend): PINs hashed with Argon2id
//     or PBKDF2 and persisted to a Storage. No native lockout.
//
//   - Hardware (go-xkms): TPM2 uses PlatformSRK password auth with TPM
//     dictionary-attack protection; PKCS#11 uses token-native C_Login /
//     C_SetPIN with the HSM's lockout policy.
//
// Higher layers inject the appropriate backend at composition time via
// qrdbserver.WithPINBackend; no transitional re-exports are kept around.
type PINBackend interface {
	// Strategy returns the backend strategy identifier (e.g. StrategySoftware,
	// StrategyTPM2, StrategyPKCS11). Used by transport handlers to decide
	// whether a backend supports a given operation.
	Strategy() StrategyID

	// Every PIN below is a sealed *secure.Secret the caller owns: a backend
	// opens it for the one call (Open under ctx) and never destroys or keeps
	// it, so no Go string copy of a PIN exists on the server. A nil PIN is
	// "no PIN".

	// SetSOPIN sets the Security Officer PIN. For first-time setup pass
	// a nil currentSOPIN; for subsequent changes both fields must be
	// supplied so the current PIN can be verified before the new one is
	// persisted.
	SetSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error

	// SetUserPIN sets the user PIN. The caller must supply the SO PIN
	// for authorization; the backend verifies it before persisting the
	// new user PIN.
	SetUserPIN(ctx context.Context, soPIN, newUserPIN *secure.Secret) error

	// ChangeSOPIN changes the SO PIN from currentSOPIN to newSOPIN.
	ChangeSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error

	// ChangeUserPIN changes the user PIN from currentUserPIN to newUserPIN.
	ChangeUserPIN(ctx context.Context, currentUserPIN, newUserPIN *secure.Secret) error

	// VerifySOPIN verifies the SO PIN using the backend's native mechanism.
	// Returns nil on success; backend-specific errors (ErrPINInvalid,
	// ErrPINNotSet, ErrTPMLocked, etc.) on failure.
	VerifySOPIN(ctx context.Context, pin *secure.Secret) error

	// VerifyUserPIN verifies the user PIN using the backend's native
	// mechanism with the same error semantics as VerifySOPIN.
	VerifyUserPIN(ctx context.Context, pin *secure.Secret) error

	// IsInitialized reports whether the backend has completed first-time
	// setup (SO PIN configured or equivalent hardware provisioning).
	IsInitialized() bool

	// SOPINSet reports whether the SO PIN has been configured.
	SOPINSet() bool

	// UserPINSet reports whether the user PIN has been configured.
	UserPINSet() bool

	// GetLockoutStatus reports the backend's native lockout state. Returns
	// nil when the backend has no lockout (software backend) so callers
	// can distinguish absent-state from cleared-state.
	GetLockoutStatus() *LockoutStatus

	// ResetLockout clears the backend's lockout counters using SO PIN
	// authorization. Returns nil unconditionally when the backend has no
	// lockout mechanism.
	ResetLockout(ctx context.Context, soPIN *secure.Secret) error
}
