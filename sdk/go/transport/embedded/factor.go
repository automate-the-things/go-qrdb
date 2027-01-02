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

package embedded

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MissingUserAuthFactorServiceError is returned by FactorClient when the
// embedded transport was constructed without WithUserAuthFactorService.
// LoginClient.BeginLogin returns it too, for a login whose challenge needs the
// account's factors, when that service is absent or cannot list them strictly
// (service.StrictUserAuthFactorLister).
type MissingUserAuthFactorServiceError struct{}

// Error returns a human-readable description.
func (e *MissingUserAuthFactorServiceError) Error() string {
	return "embedded: user auth-factor service is not configured"
}

// FactorVerifier is the per-type hardware verification adapter consumed
// by FactorClient.Verify. The embedded transport routes the incoming
// challenge to the verifier registered for the requested FactorType;
// the verifier validates the signature against the stored credential
// and returns nil on success.
//
// Implementations live in pkg/authfactors/{piv,fido2,pkcs11} (Phase 4
// adapters wrap them). Phase 3 ships the registry plumbing so consumers
// can wire production verifiers via WithFactorVerifier and tests can
// inject fakes.
type FactorVerifier interface {
	// Type returns the factor type this verifier handles.
	Type() transport.FactorType

	// Verify asserts that the challenge signature proves possession of
	// the enrolled credential. Implementations consult challenge.Nonce,
	// challenge.Signature, and challenge.MethodMetadata. The factor
	// argument is the persisted record; verifiers MUST reject revoked
	// factors (RevokedAt != nil) before performing any cryptographic
	// work.
	//
	// For a fido2 factor an accepted proof comes with its usage, whose
	// SignCount is stored against the factor record handed in; a nil usage
	// with a nil error refuses the sign-in. For the other types the usage is
	// not read and may be nil.
	Verify(ctx context.Context, factor *auth.AuthFactor, challenge transport.VerifyChallenge) (*transport.FactorUsage, error)
}

// FactorChallenger is an OPTIONAL capability a FactorVerifier may implement
// to issue a per-method, tenant-scoped login challenge during BeginLogin —
// e.g. a WebAuthn relying-party-bound PublicKeyCredentialRequestOptions, or a
// PIV nonce. Verifiers that do not implement it fall back to the generic
// random server nonce. The returned metadata is echoed to the client in
// BeginLoginResponse.ChallengeMetadata and persisted in the login session so
// it can be threaded back into Verify at FinishLogin time.
//
// BeginLogin hands the challenger the active factors of the account the hint
// names (transport.LoginChallengeRequest.Factors), so an authenticator needs no
// store of its own to list the credentials it will accept. A factor set that
// could not be read in full fails BeginLogin before the challenger is called,
// so an empty list is always an answer and never a failed read.
//
// This is the migration seam toward a single tenant-aware FactorAuthenticator:
// once every registered verifier implements both FactorChallenger and
// TenantFactorVerifier, the three interfaces collapse into one (no lasting
// shim — see Phase 2 of the unification plan).
type FactorChallenger interface {
	BeginChallenge(ctx context.Context, req transport.LoginChallengeRequest) (challenge []byte, metadata map[string]string, expiresAt time.Time, err error)
}

// TenantFactorVerifier is an OPTIONAL tenant-aware verification capability.
// When a registered verifier implements it, the login ceremony calls
// VerifyTenant (passing the tenant resolved from the authenticating
// principal) instead of Verify, so the verifier can apply per-tenant
// configuration (e.g. the WebAuthn RP id/origin) during proof verification.
type TenantFactorVerifier interface {
	VerifyTenant(ctx context.Context, tenantID string, factor *auth.AuthFactor, challenge transport.VerifyChallenge) (*transport.FactorUsage, error)
}

// verifyFactor dispatches to the tenant-aware verifier when the registered
// verifier implements TenantFactorVerifier, otherwise the base Verify.
// Centralises the tenant-vs-legacy choice for the login + factor paths.
func verifyFactor(ctx context.Context, tenantID string, v FactorVerifier, factor *auth.AuthFactor, challenge transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if tv, ok := v.(TenantFactorVerifier); ok {
		return tv.VerifyTenant(ctx, tenantID, factor, challenge)
	}
	return v.Verify(ctx, factor, challenge)
}

// mtlsFactorVerifier is go-qrdb's built-in verifier for mtls factors
// (#1803). The proof of possession is the verified peer certificate of the
// current connection, read from the context the way the transport auth
// middleware binds it (auth.VerifiedPeerCertificate). Its SHA-256
// fingerprint must equal the factor's credential (SHA-256 of the DER
// certificate), or its SPKI digest the factor's SPKI credential (renewal
// with the same keypair). No peer certificate, an unverified one, or a
// different one is refused, so an mtls login never rests on an
// out-of-band assumption.
type mtlsFactorVerifier struct{}

// NewMTLSFactorVerifier returns go-qrdb's built-in verifier for mtls factors,
// the one the embedded transport registers when the host registers none. A
// host that adds its own rule to an mtls login wraps it and registers the
// wrapper with node.WithLoginFactorVerifier (WithFactorVerifier on a bare
// transport), which replaces the built-in one: a wrapper that does not call
// Verify on it drops the proof of possession.
//
// Verify succeeds when the connection's verified peer certificate is the
// enrolled one, or a renewal with the same key pair. It refuses with a
// *MTLSProofError, or a *auth.FactorRevokedError for a revoked factor. It
// implements neither FactorChallenger nor TenantFactorVerifier.
func NewMTLSFactorVerifier() FactorVerifier { return mtlsFactorVerifier{} }

// Type returns transport.FactorTypeMTLS.
func (mtlsFactorVerifier) Type() transport.FactorType { return transport.FactorTypeMTLS }

// Verify checks the connection's verified peer certificate against the
// enrolled factor.
func (mtlsFactorVerifier) Verify(ctx context.Context, factor *auth.AuthFactor, _ transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if factor == nil {
		return nil, &MTLSProofError{Reason: "no factor resolved"}
	}
	if factor.RevokedAt != nil {
		return nil, &auth.FactorRevokedError{FactorID: factor.ID}
	}
	cert, err := auth.VerifiedPeerCertificate(ctx)
	if err != nil {
		return nil, &MTLSProofError{Reason: "no verified peer certificate on the connection: " + err.Error()}
	}
	certFP := sha256.Sum256(cert.Raw)
	if len(factor.Credential) == len(certFP) && subtle.ConstantTimeCompare(factor.Credential, certFP[:]) == 1 {
		return nil, nil
	}
	spkiFP := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	if len(factor.SPKICredential) == len(spkiFP) && subtle.ConstantTimeCompare(factor.SPKICredential, spkiFP[:]) == 1 {
		return nil, nil
	}
	return nil, &MTLSProofError{Reason: "peer certificate does not match the enrolled factor"}
}

// recordPasskeyUsage writes what a verifier read from an accepted fido2 proof
// onto the factor record it was handed. It is part of the sign-in: any reason
// the counter is not written refuses it with *transport.FactorVerificationError,
// because a proof whose counter was not stored could be accepted again.
func (t *Transport) recordPasskeyUsage(ctx context.Context, factor *auth.AuthFactor, usage *transport.FactorUsage, usedAt time.Time) error {
	if factor == nil {
		return &transport.FactorVerificationError{Reason: "no factor resolved"}
	}
	if usage == nil {
		return &transport.FactorVerificationError{FactorID: factor.ID, Reason: "the verifier returned no usage for a fido2 factor"}
	}
	recorder, ok := t.userAuthFactorSvc.(service.FactorUsageRecorder)
	if !ok {
		return &transport.FactorVerificationError{FactorID: factor.ID, Reason: "the auth factor service cannot record the usage of a fido2 factor"}
	}
	if err := recorder.RecordUsage(ctx, factor, usage.SignCount, usedAt); err != nil {
		return &transport.FactorVerificationError{FactorID: factor.ID, Reason: err.Error()}
	}
	return nil
}

// MTLSProofError reports an mtls login whose connection carries no peer
// certificate matching the enrolled factor.
type MTLSProofError struct {
	Reason string
}

// Error returns a human-readable description.
func (e *MTLSProofError) Error() string {
	return "embedded: mtls proof refused: " + e.Reason
}

// factorClient is the embedded implementation of transport.FactorClient.
// It wraps the user-side service (UserAuthFactorServicer) for
// persistence and a per-type verifier registry for hardware checks.
type factorClient struct {
	transport *Transport
}

// Compile-time interface assertion.
var _ transport.FactorClient = (*factorClient)(nil)

// factorTypeToDomain converts the SDK FactorType into the domain
// auth.AuthFactorType.
func factorTypeToDomain(t transport.FactorType) auth.AuthFactorType {
	switch t {
	case transport.FactorTypeMTLS:
		return auth.AuthFactorMTLS
	case transport.FactorTypeFIDO2:
		return auth.AuthFactorFIDO2
	case transport.FactorTypePIV:
		return auth.AuthFactorPIV
	case transport.FactorTypePKCS11:
		return auth.AuthFactorPKCS11
	default:
		return auth.AuthFactorType(string(t))
	}
}

// factorTypeFromDomain converts the domain auth.AuthFactorType back to
// the SDK FactorType.
func factorTypeFromDomain(t auth.AuthFactorType) transport.FactorType {
	switch t {
	case auth.AuthFactorMTLS:
		return transport.FactorTypeMTLS
	case auth.AuthFactorFIDO2:
		return transport.FactorTypeFIDO2
	case auth.AuthFactorPIV:
		return transport.FactorTypePIV
	case auth.AuthFactorPKCS11:
		return transport.FactorTypePKCS11
	default:
		return transport.FactorType(string(t))
	}
}

// factorToTransport projects a domain AuthFactor into the SDK Factor.
func factorToTransport(f *auth.AuthFactor) transport.Factor {
	if f == nil {
		return transport.Factor{}
	}
	out := transport.Factor{
		ID:           f.ID,
		UserID:       f.UserID,
		Type:         factorTypeFromDomain(f.Type),
		Label:        f.Label,
		Credential:   append([]byte(nil), f.Credential...),
		RegisteredAt: f.RegisteredAt,
		LastUsedAt:   f.LastUsedAt,
		RevokedAt:    f.RevokedAt,
		CreatedBy:    f.CreatedBy,
	}
	if len(f.Metadata) > 0 {
		out.Metadata = make(map[string]string, len(f.Metadata))
		for k, v := range f.Metadata {
			out.Metadata[k] = v
		}
	}
	return out
}

// factorToDomain projects an SDK Factor into the domain auth.AuthFactor.
func factorToDomain(userID uint64, f transport.Factor) *auth.AuthFactor {
	out := &auth.AuthFactor{
		ID:           f.ID,
		UserID:       userID,
		Type:         factorTypeToDomain(f.Type),
		Label:        f.Label,
		Credential:   append([]byte(nil), f.Credential...),
		RegisteredAt: f.RegisteredAt,
		LastUsedAt:   f.LastUsedAt,
		RevokedAt:    f.RevokedAt,
		CreatedBy:    f.CreatedBy,
	}
	if len(f.Metadata) > 0 {
		out.Metadata = make(map[string]string, len(f.Metadata))
		for k, v := range f.Metadata {
			out.Metadata[k] = v
		}
	}
	return out
}

// Enroll persists a new factor for the given user.
func (c *factorClient) Enroll(ctx context.Context, userID uint64, factor transport.Factor) error {
	ctx, err := c.transport.admit(ctx, "FactorClient.Enroll")
	if err != nil {
		return err
	}
	if err := c.transport.authorizeUserTarget(ctx, userID, permission.UserAuthFactorsAdd); err != nil {
		return err
	}
	if c.transport.userAuthFactorSvc == nil {
		return &MissingUserAuthFactorServiceError{}
	}
	if !factor.Type.IsValid() {
		return &transport.FactorTypeUnsupportedError{Type: string(factor.Type)}
	}
	if userID == 0 {
		return &transport.FactorNotFoundError{}
	}
	domain := factorToDomain(userID, factor)
	if err := c.transport.userAuthFactorSvc.Add(ctx, userID, domain); err != nil {
		return mapFactorError(err)
	}
	return nil
}

// List returns every factor belonging to the user.
func (c *factorClient) List(ctx context.Context, userID uint64) ([]transport.Factor, error) {
	ctx, err := c.transport.admit(ctx, "FactorClient.List")
	if err != nil {
		return nil, err
	}
	if err := c.transport.authorizeUserTarget(ctx, userID, permission.UserAuthFactorsList); err != nil {
		return nil, err
	}
	if c.transport.userAuthFactorSvc == nil {
		return nil, &MissingUserAuthFactorServiceError{}
	}
	if userID == 0 {
		return nil, &transport.FactorNotFoundError{}
	}
	factors, err := c.transport.userAuthFactorSvc.List(ctx, userID)
	if err != nil {
		return nil, mapFactorError(err)
	}
	out := make([]transport.Factor, len(factors))
	for i, f := range factors {
		out[i] = factorToTransport(f)
	}
	return out, nil
}

// Remove soft-deletes the named factor. The userID argument is
// validated for non-zero shape but is not used to look up the factor —
// the user-side service identifies factors by id alone. Callers passing
// a mismatched userID still see RBAC-level isolation upstream.
func (c *factorClient) Remove(ctx context.Context, userID uint64, factorID string) error {
	ctx, err := c.transport.admit(ctx, "FactorClient.Remove")
	if err != nil {
		return err
	}
	if err := c.transport.authorizeUserTarget(ctx, userID, permission.UserAuthFactorsRemove); err != nil {
		return err
	}
	if c.transport.userAuthFactorSvc == nil {
		return &MissingUserAuthFactorServiceError{}
	}
	if userID == 0 {
		return &transport.FactorNotFoundError{}
	}
	if factorID == "" {
		return &transport.FactorNotFoundError{FactorID: factorID}
	}
	if err := c.transport.userAuthFactorSvc.Remove(ctx, factorID, false); err != nil {
		return mapFactorError(err)
	}
	return nil
}

// Verify exercises the configured FactorVerifier for the requested
// factor type.
func (c *factorClient) Verify(ctx context.Context, userID uint64, challenge transport.VerifyChallenge) (*transport.FactorVerifyResult, error) {
	ctx, err := c.transport.admit(ctx, "FactorClient.Verify")
	if err != nil {
		return nil, err
	}
	// Verify is the challenge-response check a login flow performs against an
	// already-enrolled factor -- the same action user_authfactors:login
	// gates on every network transport's userauthfactor.Login route.
	if err := c.transport.authorizeUserTarget(ctx, userID, permission.UserAuthFactorsLogin); err != nil {
		return nil, err
	}
	if c.transport.userAuthFactorSvc == nil {
		return nil, &MissingUserAuthFactorServiceError{}
	}
	if !challenge.Type.IsValid() {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(challenge.Type)}
	}
	if userID == 0 {
		return nil, &transport.FactorNotFoundError{}
	}
	if challenge.FactorID == "" {
		return nil, &transport.FactorNotFoundError{FactorID: challenge.FactorID}
	}

	factor, err := c.transport.userAuthFactorSvc.Get(ctx, challenge.FactorID)
	if err != nil {
		return nil, mapFactorError(err)
	}
	if factor.UserID != userID {
		// Treat cross-user lookup as not-found to avoid leaking factor
		// existence to a different user.
		return nil, &transport.FactorNotFoundError{FactorID: challenge.FactorID}
	}
	if factor.RevokedAt != nil {
		return nil, &transport.FactorVerificationError{FactorID: factor.ID, Reason: "factor revoked"}
	}

	verifier := c.transport.factorVerifier(challenge.Type)
	if verifier == nil {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(challenge.Type)}
	}

	// Standalone factor verification carries no resolved principal, so no
	// tenant context is threaded here ("" = default); a tenant-aware
	// verifier must tolerate the empty tenant on this direct path. The
	// tenant-scoped path is the login ceremony (FinishLogin), which passes
	// the principal's tenant.
	usage, err := verifyFactor(ctx, "", verifier, factor, challenge)
	if err != nil {
		return nil, &transport.FactorVerificationError{FactorID: factor.ID, Reason: err.Error()}
	}

	now := time.Now().UTC()
	if factor.Type == auth.AuthFactorFIDO2 {
		if err := c.transport.recordPasskeyUsage(ctx, factor, usage, now); err != nil {
			return nil, err
		}
	} else {
		// Best-effort last-used update; failures are not fatal.
		_ = c.transport.userAuthFactorSvc.MarkUsed(ctx, factor.ID, now)
	}

	return &transport.FactorVerifyResult{
		UserID:     factor.UserID,
		FactorID:   factor.ID,
		Type:       factorTypeFromDomain(factor.Type),
		VerifiedAt: now,
	}, nil
}

// mapFactorError translates qrdb auth-package errors into the SDK
// transport-package equivalents. Errors that have no SDK counterpart
// pass through unchanged so callers can still inspect them via
// errors.As.
func mapFactorError(err error) error {
	if err == nil {
		return nil
	}
	// errors.As rather than a type switch: a service that wraps its factor
	// error for context would otherwise fall through to the default and reach
	// the caller as an unmapped qrdb-package error.
	var notFound *auth.FactorNotFoundError
	if errors.As(err, &notFound) {
		return &transport.FactorNotFoundError{FactorID: notFound.FactorID}
	}
	var unsupported *auth.FactorTypeUnsupportedError
	if errors.As(err, &unsupported) {
		return &transport.FactorTypeUnsupportedError{Type: unsupported.Type}
	}
	var exists *auth.FactorAlreadyExistsError
	if errors.As(err, &exists) {
		return &transport.FactorAlreadyEnrolledError{
			Type:     factorTypeFromDomain(exists.Type),
			FactorID: exists.FactorID,
		}
	}
	return err
}

// FactorClient returns the embedded factor client projection.
func (t *Transport) FactorClient() transport.FactorClient {
	return &factorClient{transport: t}
}

// WithUserAuthFactorService injects the qrdb UserAuthFactorServicer
// into the embedded transport. The service is consumed by FactorClient.
func WithUserAuthFactorService(svc service.UserAuthFactorServicer) Option {
	return func(t *Transport) {
		t.userAuthFactorSvc = svc
	}
}

// WithFactorVerifier registers a FactorVerifier for one factor type, keyed
// by v.Type(). The last registration for a factor type wins: a later
// WithFactorVerifier for the same type silently replaces the earlier
// verifier, which then never runs, so register exactly one verifier per
// type. Registering the same verifier again is idempotent. A nil verifier
// is ignored.
func WithFactorVerifier(v FactorVerifier) Option {
	return func(t *Transport) {
		if v == nil {
			return
		}
		t.factorVerifierMu.Lock()
		defer t.factorVerifierMu.Unlock()
		if t.factorVerifiers == nil {
			t.factorVerifiers = make(map[transport.FactorType]FactorVerifier)
		}
		t.factorVerifiers[v.Type()] = v
	}
}

// factorVerifier returns the verifier registered for the given factor
// type, or nil when none is registered.
func (t *Transport) factorVerifier(ft transport.FactorType) FactorVerifier {
	t.factorVerifierMu.RLock()
	defer t.factorVerifierMu.RUnlock()
	return t.factorVerifiers[ft]
}
