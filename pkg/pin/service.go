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
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// FIDO2PINHashSize is the CTAP2-mandated PIN hash length (first 16 bytes
// of SHA-256 of the raw PIN).
const FIDO2PINHashSize = 16

// FIDO2PINHashSetter is the callback invoked by Service whenever a PIN is
// set or changed. Authenticator integrations register one of these to
// receive the new CTAP2 hash so it can be propagated to the FIDO2
// firmware without a separate round trip.
type FIDO2PINHashSetter func(hash []byte)

// FIDO2HashVerifier is the optional interface PINBackend implementations
// expose when they can verify a CTAP2 PIN hash directly. Service falls
// back to false when the configured backend does not implement it.
type FIDO2HashVerifier interface {
	VerifyFIDO2Hash(hash []byte) bool
}

// Service is the single entry point for PIN operations across the stack.
// It validates inputs (PIN length), delegates to the configured
// PINBackend, and propagates FIDO2 PIN hashes to the authenticator via
// the registered setter callback.
type Service struct {
	backend         PINBackend
	fido2HashSetter atomic.Pointer[FIDO2PINHashSetter]
	log             *slog.Logger
}

// NewService constructs a Service backed by the given PINBackend. A nil
// log defaults to slog.Default().
func NewService(backend PINBackend, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{backend: backend, log: log}
}

// SetFIDO2HashSetter registers the callback that receives newly computed
// FIDO2 PIN hashes. Call after authenticator initialization. Passing nil
// clears the registration.
func (s *Service) SetFIDO2HashSetter(setter FIDO2PINHashSetter) {
	s.fido2HashSetter.Store(&setter)
}

// Backend returns the underlying PINBackend.
func (s *Service) Backend() PINBackend { return s.backend }

// Strategy returns the backend's strategy identifier.
func (s *Service) Strategy() StrategyID { return s.backend.Strategy() }

// SetSOPIN sets the Security Officer PIN after enforcing the minimum
// length policy.
func (s *Service) SetSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newSOPIN); err != nil {
		return err
	}
	return s.backend.SetSOPIN(ctx, currentSOPIN, newSOPIN)
}

// SetUserPIN sets the user PIN and propagates the FIDO2 hash to the
// authenticator.
// SetUserPIN sets the user PIN and propagates the FIDO2 hash to the
// authenticator. The hash is computed before the backend commits, so a PIN
// that cannot be opened fails the call with the backend unchanged, and it is
// delivered only after the backend has committed.
func (s *Service) SetUserPIN(ctx context.Context, soPIN, newUserPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newUserPIN); err != nil {
		return err
	}
	setter, hash, err := s.prepareFIDO2Hash(ctx, newUserPIN)
	if err != nil {
		return err
	}
	defer zeroBytes(hash)
	if err := s.backend.SetUserPIN(ctx, soPIN, newUserPIN); err != nil {
		return err
	}
	s.deliverFIDO2Hash(setter, hash)
	return nil
}

// ChangeSOPIN changes the Security Officer PIN after enforcing the
// minimum length policy on the new value.
func (s *Service) ChangeSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newSOPIN); err != nil {
		return err
	}
	return s.backend.ChangeSOPIN(ctx, currentSOPIN, newSOPIN)
}

// ChangeUserPIN changes the user PIN and propagates the new FIDO2 hash
// to the authenticator.
// ChangeUserPIN changes the user PIN and propagates the new FIDO2 hash
// to the authenticator. As in SetUserPIN the hash is computed before the
// backend commits and delivered only after it has, so the authenticator is
// never left on the old PIN by a rotation that went through.
func (s *Service) ChangeUserPIN(ctx context.Context, currentUserPIN, newUserPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newUserPIN); err != nil {
		return err
	}
	setter, hash, err := s.prepareFIDO2Hash(ctx, newUserPIN)
	if err != nil {
		return err
	}
	defer zeroBytes(hash)
	if err := s.backend.ChangeUserPIN(ctx, currentUserPIN, newUserPIN); err != nil {
		return err
	}
	s.deliverFIDO2Hash(setter, hash)
	return nil
}

// VerifySOPIN verifies the SO PIN against the backend's native mechanism.
func (s *Service) VerifySOPIN(ctx context.Context, pin *secure.Secret) error {
	return s.backend.VerifySOPIN(ctx, pin)
}

// VerifyUserPIN verifies the user PIN against the backend's native
// mechanism and propagates the FIDO2 hash on success so the authenticator
// can answer CTAP2 PIN verifications without a separate PIN change.
// VerifyUserPIN verifies the user PIN against the backend's native
// mechanism and propagates the FIDO2 hash on success so the authenticator
// can answer CTAP2 PIN verifications without a separate PIN change.
func (s *Service) VerifyUserPIN(ctx context.Context, pin *secure.Secret) error {
	if err := s.backend.VerifyUserPIN(ctx, pin); err != nil {
		return err
	}
	setter, hash, err := s.prepareFIDO2Hash(ctx, pin)
	if err != nil {
		s.log.Warn("FIDO2 PIN hash not pushed: the PIN could not be opened", "error", err)
		return nil
	}
	defer zeroBytes(hash)
	s.deliverFIDO2Hash(setter, hash)
	return nil
}

// IsInitialized reports whether the backend has completed setup.
func (s *Service) IsInitialized() bool { return s.backend.IsInitialized() }

// IsPINSet reports whether the user PIN has been configured. Alias for
// UserPINSet kept for caller ergonomics.
func (s *Service) IsPINSet() bool { return s.backend.UserPINSet() }

// SOPINSet reports whether the SO PIN has been configured.
func (s *Service) SOPINSet() bool { return s.backend.SOPINSet() }

// UserPINSet reports whether the user PIN has been configured.
func (s *Service) UserPINSet() bool { return s.backend.UserPINSet() }

// GetLockoutStatus returns the backend's native lockout state.
func (s *Service) GetLockoutStatus() *LockoutStatus { return s.backend.GetLockoutStatus() }

// ResetLockout clears the backend's lockout counters using SO PIN
// authorization.
func (s *Service) ResetLockout(ctx context.Context, soPIN *secure.Secret) error {
	return s.backend.ResetLockout(ctx, soPIN)
}

// VerifyFIDO2Hash verifies a CTAP2 PIN hash via the backend's optional
// FIDO2HashVerifier capability. Returns false when the hash length is
// wrong or the backend does not implement the verifier interface.
func (s *Service) VerifyFIDO2Hash(hash []byte) bool {
	if len(hash) != FIDO2PINHashSize {
		return false
	}
	if v, ok := s.backend.(FIDO2HashVerifier); ok {
		return v.VerifyFIDO2Hash(hash)
	}
	return false
}

// ComputeFIDO2PINHash returns SHA-256(pin)[:16] as required by CTAP2.
// Callers using the result for in-memory operations should treat it as
// secret and zero it after use.
func ComputeFIDO2PINHash(ctx context.Context, pin *secure.Secret) ([]byte, error) {
	var out []byte
	err := withPIN(ctx, pin, func(pb []byte) error {
		out = fido2Digest(pb)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// fido2Digest is ComputeFIDO2PINHash over the opened PIN bytes: the first
// FIDO2PINHashSize bytes of SHA-256(pin), with the full digest zeroed.
func fido2Digest(pin []byte) []byte {
	digest := sha256.Sum256(pin)
	out := make([]byte, FIDO2PINHashSize)
	copy(out, digest[:FIDO2PINHashSize])
	zeroBytes(digest[:])
	return out
}

// VerifyFIDO2PINHash compares two CTAP2 PIN hashes in constant time.
// Returns false on length mismatch.
func VerifyFIDO2PINHash(expected, actual []byte) bool {
	if len(expected) != FIDO2PINHashSize || len(actual) != FIDO2PINHashSize {
		return false
	}
	return subtle.ConstantTimeCompare(expected, actual) == 1
}

// prepareFIDO2Hash computes the FIDO2 hash of pin for the registered setter.
// With no setter registered it returns (nil, nil, nil) and opens nothing. The
// caller zeroes the hash on every return (zeroBytes is nil-safe) and hands it
// to deliverFIDO2Hash once the PIN is committed.
// fido2HashOf is ComputeFIDO2PINHash; a test replaces it to make the digest's
// open fail on its own.
var fido2HashOf = ComputeFIDO2PINHash

func (s *Service) prepareFIDO2Hash(ctx context.Context, pin *secure.Secret) (FIDO2PINHashSetter, []byte, error) {
	setter := s.fido2HashSetter.Load()
	if setter == nil || *setter == nil {
		return nil, nil, nil
	}
	hash, err := fido2HashOf(ctx, pin)
	if err != nil {
		return nil, nil, err
	}
	return *setter, hash, nil
}

// deliverFIDO2Hash hands hash to setter when there is one. The caller still
// owns hash and zeroes it.
func (s *Service) deliverFIDO2Hash(setter FIDO2PINHashSetter, hash []byte) {
	if setter == nil {
		return
	}
	setter(hash)
	s.log.Debug("pushed FIDO2 PIN hash to authenticator")
}
