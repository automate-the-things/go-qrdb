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

package transport

import (
	"context"
	"time"
)

// ---------------------------------------------------------------------------
// LoginClient types
// ---------------------------------------------------------------------------
//
// LoginClient wraps qrdb's auth.LoginResolver — the resolver maps an
// inbound (FactorType, lookup key) tuple to a (Principal, Factor) pair
// without performing hardware verification. The transport layer (this
// SDK + xkms in Phase 4) is responsible for completing the hardware
// proof before invoking BeginLogin / FinishLogin.
//
// LoginClient also exposes a session-issuance pair: BeginLogin returns
// a server-issued nonce + an opaque login-session id; FinishLogin
// consumes the proof and mints a bearer. Resolved identities round-trip
// through ResolveIdentity for callers that want to validate an existing
// bearer.

// BeginLoginRequest opens a login attempt for the given factor type.
// The transport produces a server-side nonce and binds it to a short-
// lived login-session id; the caller signs the nonce with the user's
// hardware credential and submits it via FinishLogin.
type BeginLoginRequest struct {
	// Type is the factor type the caller intends to use.
	Type FactorType `json:"type"`

	// Hint is an optional caller-supplied hint that the server uses to
	// resolve the candidate user (e.g. a username or a tenant id). An
	// empty hint is permitted — the caller may identify the user only
	// via the factor's lookup key in FinishLogin.
	Hint string `json:"hint,omitempty"`

	// TenantID scopes the login attempt to a tenant so the registered
	// factor authenticator can apply per-tenant configuration when it
	// issues the challenge (e.g. the WebAuthn relying-party id/origin).
	// Empty selects the default/global configuration.
	TenantID string `json:"tenantID,omitempty"`
}

// FactorUsage is what a factor verifier read from the proof it accepted
// (embedded.FactorVerifier). It is built in process and never crosses the
// wire. A fido2 sign-in needs one: without it the sign-in is refused.
type FactorUsage struct {
	// SignCount is the signature counter of the assertion. The sign-in
	// stores it on the fido2 factor before a session is issued. It is not
	// read for the other factor types.
	SignCount uint32

	// CloneWarning is true when the counter did not advance as the verifier
	// expects of one authenticator. go-qrdb does not act on it: a verifier
	// that wants such a proof refused returns an error.
	CloneWarning bool
}

// LoginChallengeRequest is what the login ceremony hands a factor
// authenticator that issues its own challenge (embedded.FactorChallenger).
// It is built in process and never crosses the wire.
type LoginChallengeRequest struct {
	// TenantID is the tenant the login was begun in, as the caller gave it
	// in BeginLoginRequest.TenantID.
	TenantID string

	// Type is the factor type the login was begun with.
	Type FactorType

	// Hint is the caller's BeginLoginRequest.Hint. It is unverified: no
	// proof has been presented yet.
	Hint string

	// Factors are the active factors of Type enrolled for the account Hint
	// names in TenantID, by e-mail address or else by username. It is empty
	// when Hint is empty or names no account, when the account may not
	// authenticate, and when it holds no active factor of Type. Those cases
	// are deliberately not told apart here. An authenticator that answers an
	// empty list differently from a full one tells an unauthenticated caller
	// which accounts exist.
	Factors []Factor
}

// BeginLoginResponse carries the server-issued login challenge.
type BeginLoginResponse struct {
	// SessionID is the opaque login-session identifier. Callers must
	// echo it back in FinishLogin.
	SessionID string `json:"sessionID"`

	// Nonce is the bytes the user's hardware must sign. For a generic
	// factor this is a random server nonce; for a method-specific
	// authenticator (e.g. WebAuthn) it is the challenge bytes the
	// authenticator issued.
	Nonce []byte `json:"nonce"`

	// ChallengeMetadata carries method-specific challenge data the client
	// needs to complete the ceremony and must echo back in FinishLogin
	// (e.g. WebAuthn PublicKeyCredentialRequestOptions, PIV slot id).
	// Nil for generic nonce challenges.
	ChallengeMetadata map[string]string `json:"challengeMetadata,omitempty"`

	// ExpiresAt is the deadline by which FinishLogin must be invoked.
	ExpiresAt time.Time `json:"expiresAt"`
}

// FinishLoginRequest carries the result of the hardware-signing step.
// The Type and LookupKey fields locate the enrolled factor; Signature
// proves possession.
type FinishLoginRequest struct {
	// SessionID echoes the value returned by BeginLogin.
	SessionID string `json:"sessionID"`

	// Type is the factor type used to authenticate.
	Type FactorType `json:"type"`

	// LookupKey is the canonical credential lookup key for the factor.
	LookupKey []byte `json:"lookupKey"`

	// AltLookupKeys are ordered fallback lookup keys tried when LookupKey
	// does not resolve. The canonical use is mTLS / PIV login: LookupKey
	// carries the renewal-stable SPKI key and AltLookupKeys carries the
	// legacy SHA-256(cert) key so factors enrolled before SPKI indexing
	// keep resolving. Fallback happens inside one FinishLogin call because
	// the login session is consumed before resolution.
	AltLookupKeys [][]byte `json:"altLookupKeys,omitempty"`

	// Signature is the type-specific proof produced by the hardware.
	Signature []byte `json:"signature"`

	// MethodMetadata carries factor-specific extras (FIDO2 authenticator
	// data, PIV slot id, etc.).
	MethodMetadata map[string]string `json:"methodMetadata,omitempty"`
}

// FinishLoginResponse delivers the session the host's issuer minted and,
// after a login, the resolved identity.
type FinishLoginResponse struct {
	// Bearer is the opaque token the caller stores and presents on
	// subsequent requests via SessionClient.ResolveIdentity.
	Bearer string `json:"bearer"`

	// Identity is the resolved authenticated entity. Nil on a
	// LoginClient.Refresh response.
	Identity *Identity `json:"identity"`

	// ExpiresAt is the bearer's expiry time.
	ExpiresAt time.Time `json:"expiresAt"`

	// RefreshToken is the opaque credential LoginClient.Refresh exchanges
	// for a new session. Empty when the host's issuer minted none.
	RefreshToken string `json:"refreshToken,omitempty"`

	// RefreshExpiresAt is the refresh token's expiry time, and the zero
	// time when RefreshToken is empty.
	RefreshExpiresAt time.Time `json:"refreshExpiresAt,omitzero"`

	// FactorID is the factor that authorised this login. Empty on a
	// LoginClient.Refresh response.
	FactorID string `json:"factorID,omitempty"`
}

// ---------------------------------------------------------------------------
// LoginClient interface
// ---------------------------------------------------------------------------

// LoginClient is the SDK surface for the qrdb login resolver and
// session issuer. The pair Begin / Finish models a stateful challenge
// exchange so transports can plug the round-trip into their native
// session model (HTTP cookies, gRPC metadata, native QUIC streams).
//
// ResolveIdentity is the bearer-validation entry point — given a token
// previously minted by FinishLogin (or an externally minted bearer that
// the daemon recognises), it returns the live Identity.
type LoginClient interface {
	// ResolveIdentity returns the live Identity bound to the given
	// session bearer. Returns InvalidBearerError when the bearer is
	// unknown or expired.
	ResolveIdentity(ctx context.Context, sessionToken string) (*Identity, error)

	// BeginLogin opens a login attempt and returns the server-issued
	// nonce + opaque session id.
	BeginLogin(ctx context.Context, req BeginLoginRequest) (*BeginLoginResponse, error)

	// FinishLogin consumes the hardware-signed nonce, resolves the
	// (Type, LookupKey) tuple to a user, has the host's session issuer
	// mint a session, and returns the session and the resolved identity.
	FinishLogin(ctx context.Context, req FinishLoginRequest) (*FinishLoginResponse, error)

	// Refresh hands refreshToken to the host's session issuer and returns
	// the new session: Bearer, ExpiresAt, RefreshToken and
	// RefreshExpiresAt. Identity is nil and FactorID is empty, because no
	// login ran; resolve the new bearer with ResolveIdentity. Returns
	// InvalidBearerError when the token is unknown, expired or revoked.
	Refresh(ctx context.Context, refreshToken string) (*FinishLoginResponse, error)

	// Logout invalidates the bearer so subsequent ResolveIdentity calls
	// return InvalidBearerError.
	Logout(ctx context.Context, sessionToken string) error
}
