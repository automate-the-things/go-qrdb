// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pin

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// ErrBackendNotConfigured is returned when an operation needs the SO or User
// PIN and no PINBackend has been injected. It fails closed: there is no
// in-memory or plaintext fallback.
var ErrBackendNotConfigured = errors.New("pin: no PIN backend configured; PIN-gated operations are refused")

// Provision is the single path that establishes a node's SO and User PINs.
// Barrier initialization and the initialization ceremony both call it, so
// whichever runs first sets the PINs and the other, supplying the same PINs,
// verifies them instead of failing on "already set". A PIN that is already
// set and does not match is refused with the backend's own error — Provision
// never overwrites a PIN. The SO PIN comparison counts against the lockout
// counter of the caller in ctx (ForCaller).
//
// Empty soPIN and userPIN is a no-op (nothing to provision). A userPIN
// without a soPIN is refused with ErrSOPINRequired, because the User PIN is
// set under SO PIN authorization. PINs are compared by the backend (hashed,
// constant-time for the software backend), never with ==.
func Provision(ctx context.Context, backend PINBackend, soPIN, userPIN *secure.Secret) error {
	if soPIN == nil && userPIN == nil {
		return nil
	}
	if backend == nil {
		return ErrBackendNotConfigured
	}
	backend = ForCaller(ctx, backend)
	if soPIN == nil {
		return ErrSOPINRequired
	}
	createdSO := false
	if backend.SOPINSet() {
		if err := backend.VerifySOPIN(ctx, soPIN); err != nil {
			return err
		}
	} else {
		// Open and validate the User PIN this call will set before the SO
		// PIN is committed, so a User PIN that is too short or cannot be
		// opened leaves no SO record behind.
		if userPIN != nil && !backend.UserPINSet() {
			if err := checkPINLength(ctx, userPIN); err != nil {
				return err
			}
		}
		if err := backend.SetSOPIN(ctx, nil, soPIN); err != nil {
			return err
		}
		createdSO = true
	}
	if userPIN == nil {
		return nil
	}
	if backend.UserPINSet() {
		return backend.VerifyUserPIN(ctx, userPIN)
	}
	if err := backend.SetUserPIN(ctx, soPIN, userPIN); err != nil {
		if createdSO {
			rollbackCreatedSOPIN(backend)
		}
		return err
	}
	return nil
}

// rollbackCreatedSOPIN undoes the SO PIN a failed Provision call set itself,
// so a retry -- with a different SO PIN, if the operator chooses -- starts
// from an unprovisioned node. Only a backend that implements
// ProvisionRollback can; the rollback is best effort, the caller already has
// the error that triggered it. An SO PIN that was set before the call is
// never rolled back (Provision only reaches here when it set the SO PIN and
// no User PIN was set).
func rollbackCreatedSOPIN(backend PINBackend) {
	if r, ok := backend.(ProvisionRollback); ok {
		_ = r.RollbackProvision()
	}
}

// VerifyProvisioned authenticates soPIN and userPIN against the PINs the
// backend already holds, and never sets one. It lets a caller refuse a wrong
// or locked-out PIN before doing anything costly -- the initialization
// ceremony runs it before any CA signing on a retry (go-qrdb#1129).
//
// A nil backend, or a backend with no PIN set, returns nil: there is nothing
// to check yet and Provision does the setting. With the SO PIN set, an empty
// soPIN is refused with ErrSOPINRequired and any other is compared by the
// backend; with the User PIN set, a non-empty userPIN is compared too. The
// SO PIN comparison counts against the lockout counter of the caller in ctx
// (ForCaller).
func VerifyProvisioned(ctx context.Context, backend PINBackend, soPIN, userPIN *secure.Secret) error {
	if backend == nil {
		return nil
	}
	backend = ForCaller(ctx, backend)
	if backend.SOPINSet() {
		if soPIN == nil {
			return ErrSOPINRequired
		}
		if err := backend.VerifySOPIN(ctx, soPIN); err != nil {
			return err
		}
	}
	if backend.UserPINSet() && userPIN != nil {
		return backend.VerifyUserPIN(ctx, userPIN)
	}
	return nil
}

// ProvisionRollback is an OPTIONAL capability a PINBackend may implement to
// undo a Provision call whose caller failed LATER in the same logical
// transaction (go-qrdb#560 review B3): ceremony Initialize provisions the
// SO/User PINs before enrolling M-of-N officers, and a failure partway
// through that enrollment -- a CA signing fault, a persist I/O error --
// must not leave the PINs provisioned while the officers that would have
// made the ceremony usable are rolled back, since Provision's own
// idempotent re-verify would then force a corrected retry to supply the
// SAME PINs rather than genuinely new ones.
//
// Reached by type assertion, exactly like FIDO2HashVerifier above: not
// every backend can support it. *SoftwareBackend un-sets its in-memory
// state so a retry within the SAME process provisions cleanly; a hardware
// backend (TPM2, PKCS#11) that has already committed an irreversible
// native provisioning step must not claim to -- RollbackProvision's
// absence (no type assertion match) is the correct answer for one, not an
// error, and ceremony.Initialize's rollback is best-effort for exactly
// that reason.
type ProvisionRollback interface {
	// RollbackProvision reverts a Provision call that has not been acted on
	// by anything outside the caller's own failed transaction. It is always
	// safe to call when nothing was ever provisioned (a no-op).
	RollbackProvision() error
}

// RequireProvisionedSOPIN gates an operation that is meaningful only once the
// node has an SO PIN -- a rekey, a holder revocation -- behind it. Unlike
// RequireSOPIN it does not admit the call when no SO PIN has been
// provisioned: it refuses with ErrPINNotSet, since there is nothing to check
// the presented PIN against. With no backend it fails closed with
// ErrBackendNotConfigured. The comparison counts against the lockout counter
// of the caller in ctx (ForCaller).
func RequireProvisionedSOPIN(ctx context.Context, backend PINBackend, soPIN *secure.Secret) error {
	if backend == nil {
		return ErrBackendNotConfigured
	}
	backend = ForCaller(ctx, backend)
	if !backend.SOPINSet() {
		return ErrPINNotSet
	}
	return backend.VerifySOPIN(ctx, soPIN)
}

// RequireSOPIN gates an administrative operation behind SO PIN
// authorization. With no backend it fails closed. With a backend on which no
// SO PIN has been provisioned it admits the call: the node has no PIN to
// check yet, and provisioning one is the first administrative act. The
// comparison counts against the lockout counter of the caller in ctx
// (ForCaller).
func RequireSOPIN(ctx context.Context, backend PINBackend, soPIN *secure.Secret) error {
	if backend == nil {
		return ErrBackendNotConfigured
	}
	backend = ForCaller(ctx, backend)
	if !backend.SOPINSet() {
		return nil
	}
	return backend.VerifySOPIN(ctx, soPIN)
}
