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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/authfactors"

// ---------------------------------------------------------------------------
// Auth factor registry (pkg/authfactors)
//
// These types come from pkg/authfactors, the pluggable factor-registry layer,
// distinct from the pkg/auth login-resolution types re-exported in
// types_authfactor.go.
// ---------------------------------------------------------------------------

// AuthFactorRegistry holds the registered pluggable authentication factors.
type AuthFactorRegistry = authfactors.FactorRegistry

// AuthFactorPlugin is a single pluggable authentication factor. (Aliases
// pkg/authfactors.Factor.)
type AuthFactorPlugin = authfactors.Factor

// AuthFactorEnrollParams carries the inputs for enrolling a pluggable factor.
type AuthFactorEnrollParams = authfactors.EnrollParams

// AuthFactorEnrollment is the result of enrolling a pluggable factor.
type AuthFactorEnrollment = authfactors.Enrollment

// AuthFactorChallenge is a challenge issued by a pluggable factor.
type AuthFactorChallenge = authfactors.Challenge

// AuthFactorResponse is a response to a pluggable factor challenge.
type AuthFactorResponse = authfactors.Response

// FactorAlreadyRegisteredError is returned when registering a factor type that
// is already registered.
type FactorAlreadyRegisteredError = authfactors.FactorAlreadyRegisteredError

// NewFactorRegistry creates a new empty AuthFactorRegistry.
var NewFactorRegistry = authfactors.NewFactorRegistry

// ---------------------------------------------------------------------------
// Auth factor registry errors and ID helpers (pkg/authfactors)
// ---------------------------------------------------------------------------

// AuthFactorEnrollmentInvalidError is returned when enrollment input is
// invalid. (Aliases pkg/authfactors.EnrollmentInvalidError.)
type AuthFactorEnrollmentInvalidError = authfactors.EnrollmentInvalidError

// AuthFactorChallengeExpiredError is returned when a challenge has expired.
// (Aliases pkg/authfactors.ChallengeExpiredError.)
type AuthFactorChallengeExpiredError = authfactors.ChallengeExpiredError

// AuthFactorVerificationFailedError is returned when factor verification
// fails. (Aliases pkg/authfactors.VerificationFailedError.)
type AuthFactorVerificationFailedError = authfactors.VerificationFailedError

// AuthFactorMismatchError is returned when VerifyFactor names a factor other
// than the one the challenge's enrollment was made with. The enrollment's
// factor is authoritative and the challenge is consumed.
// (Aliases pkg/authfactors.FactorMismatchError.)
type AuthFactorMismatchError = authfactors.FactorMismatchError

// AuthFactorHardwareUnavailableError is returned when the underlying hardware
// device (HSM, smart card reader, FIDO2 authenticator) cannot be reached.
// (Aliases pkg/authfactors.HardwareUnavailableError.)
//
// qrdb ships no Factor implementation: hardware verification is performed by
// an injected out-of-repo factor (go-xkms), which is therefore the only thing
// that can produce this condition. Both transports already map it to 503, but
// until go-qrdb#243 it was the one error on the Factor seam with no SDK
// surface, so no consumer could construct the error the handler was waiting
// for. Exported here beside its three siblings for that reason.
type AuthFactorHardwareUnavailableError = authfactors.HardwareUnavailableError

// ErrAuthFactorHardwareUnavailable is the sentinel form of the same condition,
// for a factor that has no per-device detail to report. Both transports match
// it alongside the struct type. (Aliases pkg/authfactors.ErrHardwareUnavailable.)
var ErrAuthFactorHardwareUnavailable = authfactors.ErrHardwareUnavailable

// NewAuthFactorEnrollmentID generates a new unique enrollment identifier.
var NewAuthFactorEnrollmentID = authfactors.NewEnrollmentID

// NewAuthFactorChallengeID generates a new unique challenge identifier.
var NewAuthFactorChallengeID = authfactors.NewChallengeID
